// Signaling server for "untill we meet again".
// It ONLY introduces two players to each other (room codes + WebRTC handshake
// messages). Gameplay traffic never passes through here: it goes peer-to-peer.

const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = parseInt(process.env.PORT || "9080", 10);
const MAX_PLAYERS = 2;                 // host + 1 guest
const MAX_ROOMS = 5000;
const MAX_CONNECTIONS_PER_IP = 20;
const ROOM_IDLE_LIMIT_MS = 60 * 60 * 1000; // close rooms older than 1 hour
const ALPHABET = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"; // no I, L, O, 0, 1
const CODE_LENGTH = 5;
const MAX_SDP_LENGTH = 16 * 1024;

/** @type {Map<string, {code: string, host: any, guests: Map<number, any>, nextId: number, created: number}>} */
const rooms = new Map();
const connectionsPerIp = new Map();

function makeCode() {
  for (let attempt = 0; attempt < 50; attempt++) {
    let code = "";
    for (let i = 0; i < CODE_LENGTH; i++) {
      code += ALPHABET[Math.floor(Math.random() * ALPHABET.length)];
    }
    if (!rooms.has(code)) return code;
  }
  return null;
}

function send(ws, obj) {
  if (ws && ws.readyState === ws.OPEN) ws.send(JSON.stringify(obj));
}

function sendError(ws, code) {
  send(ws, { type: "error", code });
}

function closeRoom(room, notifyGuests) {
  rooms.delete(room.code);
  if (notifyGuests) {
    for (const guest of room.guests.values()) {
      send(guest, { type: "room_closed" });
      guest.room = null;
    }
  }
  room.guests.clear();
}

function leaveRoom(ws) {
  const room = ws.room;
  if (!room) return;
  ws.room = null;
  if (ws.peerId === 1) {
    closeRoom(room, true);
  } else {
    room.guests.delete(ws.peerId);
    send(room.host, { type: "peer_left", id: ws.peerId });
  }
}

function handleCreate(ws) {
  if (ws.room) return sendError(ws, "already_in_room");
  if (rooms.size >= MAX_ROOMS) return sendError(ws, "server_busy");
  const code = makeCode();
  if (!code) return sendError(ws, "server_busy");
  const room = { code, host: ws, guests: new Map(), nextId: 2, created: Date.now() };
  rooms.set(code, room);
  ws.room = room;
  ws.peerId = 1;
  send(ws, { type: "created", room: code });
}

function handleJoin(ws, msg) {
  if (ws.room) return sendError(ws, "already_in_room");
  const code = String(msg.room || "").trim().toUpperCase();
  if (code.length !== CODE_LENGTH) return sendError(ws, "invalid_code");
  const room = rooms.get(code);
  if (!room) return sendError(ws, "room_not_found");
  if (room.guests.size + 1 >= MAX_PLAYERS) return sendError(ws, "room_full");

  const id = room.nextId++;
  room.guests.set(id, ws);
  ws.room = room;
  ws.peerId = id;
  send(ws, { type: "joined", room: code, id });
  send(room.host, { type: "peer_joined", id });
}

function handleRelay(ws, msg) {
  const room = ws.room;
  if (!room) return sendError(ws, "not_in_room");
  const to = Number(msg.to);
  const target = to === 1 ? room.host : room.guests.get(to);
  if (!target || to === ws.peerId) return;

  const out = { type: msg.type, from: ws.peerId };
  if (msg.type === "offer" || msg.type === "answer") {
    if (typeof msg.sdp !== "string" || msg.sdp.length > MAX_SDP_LENGTH) return;
    out.sdp = msg.sdp;
  } else if (msg.type === "candidate") {
    if (typeof msg.sdp !== "string" || msg.sdp.length > 2048) return;
    out.mid = String(msg.mid || "").slice(0, 64);
    out.index = Number(msg.index) | 0;
    out.sdp = msg.sdp;
  }
  send(target, out);
}

const server = http.createServer((req, res) => {
  // Health check endpoint (hosting platforms like to poke it).
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end(`ok rooms=${rooms.size}\n`);
});

const wss = new WebSocketServer({ server, maxPayload: 32 * 1024 });

wss.on("connection", (ws, req) => {
  const ip = (req.headers["x-forwarded-for"] || req.socket.remoteAddress || "?")
    .toString().split(",")[0].trim();
  const count = (connectionsPerIp.get(ip) || 0) + 1;
  if (count > MAX_CONNECTIONS_PER_IP) {
    ws.close(1008, "too many connections");
    return;
  }
  connectionsPerIp.set(ip, count);

  ws.room = null;
  ws.peerId = 0;
  ws.isAlive = true;
  ws.msgBudget = 200;                       // simple rate limit
  ws.on("pong", () => { ws.isAlive = true; });

  ws.on("message", (data, isBinary) => {
    if (isBinary) return;
    if (--ws.msgBudget < 0) return;
    let msg;
    try { msg = JSON.parse(data.toString()); } catch { return; }
    if (!msg || typeof msg.type !== "string") return;

    switch (msg.type) {
      case "create": return handleCreate(ws);
      case "join": return handleJoin(ws, msg);
      case "offer":
      case "answer":
      case "candidate": return handleRelay(ws, msg);
      case "leave": return leaveRoom(ws);
    }
  });

  ws.on("close", () => {
    leaveRoom(ws);
    const left = (connectionsPerIp.get(ip) || 1) - 1;
    if (left <= 0) connectionsPerIp.delete(ip); else connectionsPerIp.set(ip, left);
  });
  ws.on("error", () => {});
});

// Keep-alive pings + rate-limit refill + stale room cleanup.
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

setInterval(() => {
  for (const ws of wss.clients) ws.msgBudget = 200;
  const now = Date.now();
  for (const room of [...rooms.values()]) {
    if (now - room.created > ROOM_IDLE_LIMIT_MS) closeRoom(room, true);
  }
}, 10000);

server.listen(PORT, () => {
  console.log(`Signaling server listening on port ${PORT}`);
});
