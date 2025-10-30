// socket_server.js
import http from "http";
import express from "express";
import { Server } from "socket.io";
import jwt from "jsonwebtoken";
import dotenv from "dotenv";
import {
  S3Client,
  GetObjectCommand,
  PutObjectCommand,
  HeadObjectCommand
} from "@aws-sdk/client-s3";
import { v4 as uuidv4 } from "uuid";

dotenv.config();

const PORT = process.env.PORT || 5000;
const JWT_SECRET = process.env.JWT_SECRET || "dev-secret";

// Wasabi / S3 config
const WASABI_ENDPOINT = process.env.WASABI_ENDPOINT;
const WASABI_REGION = process.env.WASABI_REGION || "ap-northeast-1";
const WASABI_BUCKET = process.env.WASABI_BUCKET;
const WASABI_ACCESS_KEY_ID = process.env.WASABI_ACCESS_KEY_ID;
const WASABI_SECRET_ACCESS_KEY = process.env.WASABI_SECRET_ACCESS_KEY;

if (!WASABI_BUCKET || !WASABI_ACCESS_KEY_ID || !WASABI_SECRET_ACCESS_KEY) {
  console.warn("[WARN] Wasabi env vars missing. Message persistence will fail.");
}

const s3 = new S3Client({
  region: WASABI_REGION,
  endpoint: WASABI_ENDPOINT,
  forcePathStyle: true,
  credentials: {
    accessKeyId: WASABI_ACCESS_KEY_ID,
    secretAccessKey: WASABI_SECRET_ACCESS_KEY,
  },
});

// util: message room key (per 1:1)
function roomKey(a, b) {
  // canonical room name (sorted) -> caution: mobiles must be normalized consistently
  const room = [a, b].sort().join("::");
  return `messages/${room}.json`;
}

// Helper: read JSON file from Wasabi, return array of messages (or empty)
async function readMessagesFromWasabi(Key) {
  try {
    // check existence
    await s3.send(new HeadObjectCommand({ Bucket: WASABI_BUCKET, Key }));
  } catch (e) {
    // not found -> return empty
    if (e.$metadata && e.$metadata.httpStatusCode === 404) return [];
    // sometimes HeadObject throws generic; try to GetObject
  }

  try {
    const res = await s3.send(new GetObjectCommand({ Bucket: WASABI_BUCKET, Key }));
    const chunks = [];
    for await (const chunk of res.Body) chunks.push(chunk);
    const txt = Buffer.concat(chunks).toString("utf-8");
    const parsed = JSON.parse(txt || "[]");
    if (!Array.isArray(parsed)) return [];
    return parsed;
  } catch (err) {
    console.error("readMessagesFromWasabi error:", err.message || err);
    return [];
  }
}

// Helper: write messages array to Wasabi (overwrite), with small retry loop
async function writeMessagesToWasabi(Key, messages, maxRetries = 5) {
  const Body = Buffer.from(JSON.stringify(messages, null, 2));
  let attempt = 0;
  while (attempt < maxRetries) {
    try {
      await s3.send(new PutObjectCommand({
        Bucket: WASABI_BUCKET,
        Key,
        Body,
        ContentType: "application/json",
        ACL: "private",
      }));
      return true;
    } catch (err) {
      attempt++;
      console.warn(`Wasabi write attempt ${attempt} failed for ${Key}:`, err.message || err);
      await new Promise(r => setTimeout(r, 200 + attempt * 200));
    }
  }
  throw new Error(`Failed to write ${Key} after ${maxRetries} attempts`);
}

// Append message with safe read-modify-write and return saved message object
async function persistMessage(roomKeyName, message) {
  // simple retry on concurrency — read current, push, sort (by ts), write.
  const MAX_RETRIES = 5;
  for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {
    try {
      const arr = await readMessagesFromWasabi(roomKeyName);
      arr.push(message);
      // optional: keep sorted
      arr.sort((a, b) => (a.ts || 0) - (b.ts || 0));
      await writeMessagesToWasabi(roomKeyName, arr);
      return message;
    } catch (err) {
      console.warn(`persistMessage attempt ${attempt} failed:`, err.message || err);
      if (attempt === MAX_RETRIES) throw err;
      await new Promise(r => setTimeout(r, 150 * attempt));
    }
  }
}

// helper: mark messages delivered for a recipient (update messages with delivered flag)
async function markDelivered(roomKeyName, recipientMobile) {
  const MAX_RETRIES = 5;
  for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {
    try {
      const arr = await readMessagesFromWasabi(roomKeyName);
      let changed = false;
      for (const m of arr) {
        if (m.to === recipientMobile && (!m.delivered || m.delivered === false)) {
          m.delivered = true;
          m.deliveredAt = Date.now();
          changed = true;
        }
      }
      if (changed) await writeMessagesToWasabi(roomKeyName, arr);
      return changed;
    } catch (err) {
      console.warn(`markDelivered attempt ${attempt} failed:`, err.message || err);
      if (attempt === MAX_RETRIES) throw err;
      await new Promise(r => setTimeout(r, 150 * attempt));
    }
  }
}

// ================= Socket logic =================
const app = express();
const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: "*", // mobile apps / webviews
    credentials: false,
  },
  pingTimeout: 30000,
});

const online = new Map(); // mobile -> socket.id (single connection per mobile). For multi-connections use Map<mobile, Set<socketId>>

io.use((socket, next) => {
  const token = socket.handshake.auth?.token;
  if (!token) return next(new Error("Authentication error: no token"));
  try {
    const payload = jwt.verify(token, JWT_SECRET);
    socket.user = payload; // must include mobile number as payload.sub
    next();
  } catch (err) {
    console.error("JWT verify failed:", err.message || err);
    next(new Error("Invalid token"));
  }
});

io.on("connection", (socket) => {
  const mobile = socket.user?.sub;
  if (!mobile) {
    socket.disconnect(true);
    return;
  }
  console.log("user connected:", mobile, socket.id);
  online.set(mobile, socket.id);

  // On connect: deliver any pending messages to this user (messages where to === mobile and delivered != true)
  (async () => {
    try {
      // approach: find rooms that include this mobile - for scale you'd store per-user inbox index, but here we assume naming convention for 1:1
      // For efficiency: we can read a 'users/index' file or enumerate known chats — here we'll look up a per-user inbox file key
      const inboxKey = `inbox/${mobile}.json`;
      // We'll maintain an inbox file that lists message refs (room, messageId) for undelivered messages. If you didn't maintain an inbox, fallback:
      // Fallback: scan nothing (expensive). Recommend maintaining per-recipient inbox pointers on persist.
      // Try inbox flow first:
      try {
        const inbox = await readMessagesFromWasabi(inboxKey); // array of { roomKey, messageId }
        if (Array.isArray(inbox) && inbox.length) {
          for (const entry of inbox) {
            try {
              // load room messages and find the message by id
              const msgs = await readMessagesFromWasabi(entry.roomKey);
              const msg = msgs.find(m => m.id === entry.messageId);
              if (msg) {
                // emit to this socket
                socket.emit("private_message", msg);
                // mark delivered within room
                await markDelivered(entry.roomKey, mobile);
              }
            } catch (e) {
              console.warn("failed to deliver inbox entry", e.message || e);
            }
          }
          // clear inbox after delivery
          await writeMessagesToWasabi(inboxKey, []);
        }
      } catch (ie) {
        // if no inbox exists, ignore — alternative approach would be scanning rooms (not implemented here)
        // console.log("No inbox file or failed to read inbox:", ie.message||ie);
      }
    } catch (err) {
      console.error("Error delivering pending messages on connect:", err.message || err);
    }
  })();

  // allow the client to join a specific room (for 1:1)
  socket.on("join_room", ({ room }) => {
    socket.join(room);
    console.log(`${mobile} joined room ${room}`);
  });

  socket.on("leave_room", ({ room }) => {
    socket.leave(room);
  });

  // typing indicator
  socket.on("typing", ({ to, typing }) => {
    const toSocketId = online.get(to);
    if (toSocketId) io.to(toSocketId).emit("peer_typing", { from: mobile, typing: !!typing });
  });

  // handle private message
  socket.on("private_message", async (msg, callback) => {
    // msg: { id: tempId, from, to, text, ts? }
    try {
      if (!msg || msg.from !== mobile) {
        if (typeof callback === "function") callback({ ok: false, reason: "invalid sender" });
        return;
      }

      // create server-side canonical message object
      const serverId = `m_${Date.now()}_${Math.floor(Math.random() * 9000)}`;
      const message = {
        id: serverId,
        clientTempId: msg.id, // to help client map optimistic UI
        from: msg.from,
        to: msg.to,
        text: msg.text,
        ts: Date.now(),
        status: "sent",      // statuses: sent -> delivered -> read
      };

      const rk = roomKey(msg.from, msg.to); // e.g., messages/+911234::+919999.json

      // persist message to Wasabi
      try {
        await persistMessage(rk, message);
      } catch (err) {
        console.error("Failed to persist message:", err.message || err);
        if (typeof callback === "function") callback({ ok: false, reason: "persist_failed" });
        return;
      }

      // attempt real-time delivery: emit to room and direct if recipient online
      const room = [msg.from, msg.to].sort().join("::");
      io.to(room).emit("private_message", message);

      const toSocketId = online.get(msg.to);
      if (toSocketId) {
        // recipient is online -> mark delivered
        try {
          await markDelivered(rk, msg.to);
        } catch (err) {
          console.warn("markDelivered failed:", err.message || err);
        }
      } else {
        // recipient offline -> add to recipient inbox pointer for later delivery
        const inboxKey = `inbox/${msg.to}.json`;
        try {
          // append { roomKey: rk, messageId: message.id } to inbox
          const inboxArr = await readMessagesFromWasabi(inboxKey);
          inboxArr.push({ roomKey: rk, messageId: message.id });
          await writeMessagesToWasabi(inboxKey, inboxArr);
        } catch (ie) {
          console.warn("failed to update inbox for offline user:", ie.message || ie);
        }
      }

      // ack to sender with serverId
      if (typeof callback === "function") callback({ ok: true, serverId: message.id, ts: message.ts });

    } catch (err) {
      console.error("private_message handler error:", err.message || err);
      if (typeof callback === "function") callback({ ok: false, reason: "server_error" });
    }
  });

  socket.on("disconnect", () => {
    console.log("user disconnected:", mobile, socket.id);
    if (online.get(mobile) === socket.id) online.delete(mobile);
  });
});

server.listen(PORT, () => console.log(`Socket server listening on ${PORT}`));