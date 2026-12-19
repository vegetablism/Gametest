const http = require("node:http");
const { WebSocketServer, WebSocket } = require("ws");
const { randomInt } = require("node:crypto");

const PORT = Number(process.env.PORT || 8080);
const server = http.createServer((req, res) => {
  if (req.url === "/health" || req.url === "/") {
    res.writeHead(200, { "content-type": "text/plain" });
    res.end("Bone Crypt multiplayer server is running\n");
    return;
  }
  res.writeHead(404);
  res.end("Not found\n");
});
const MAX_PLAYERS = 4; // includes the host
const CODE_CHARS = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
const rooms = new Map();
const peers = new Map();
const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 });

function send(ws, data) {
  if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data));
}
function makeCode() {
  let code;
  do {
    code = Array.from({ length: 4 }, () => CODE_CHARS[randomInt(CODE_CHARS.length)]).join("");
  } while (rooms.has(code));
  return code;
}
function safeClose(ws, code = 1008, reason = "Invalid request") {
  try { ws.close(code, reason); } catch {}
}
function removePeer(ws) {
  const peer = peers.get(ws);
  if (!peer) return;
  peers.delete(ws);
  const room = rooms.get(peer.code);
  if (!room) return;

  if (peer.role === "host") {
    rooms.delete(peer.code);
    for (const client of room.clients) {
      peers.delete(client);
      send(client, { t: "hostgone" });
      safeClose(client, 1000, "Host disconnected");
    }
  } else {
    room.clients.delete(ws);
    send(room.host, { t: "left", id: peer.id });
  }
}

wss.on("connection", (ws) => {
  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }
    if (!msg || typeof msg !== "object") return;

    const peer = peers.get(ws);

    // First message must create or join a room.
    if (!peer) {
      if (msg.t === "host") {
        const code = makeCode();
        rooms.set(code, { host: ws, clients: new Set() });
        peers.set(ws, { role: "host", code });
        send(ws, { t: "hosted", code });
        return;
      }
      if (msg.t === "join" && typeof msg.code === "string") {
        const code = msg.code.trim().toUpperCase();
        const room = rooms.get(code);
        if (!room) { send(ws, { t: "nocode" }); safeClose(ws, 1000, "Room not found"); return; }
        if (room.clients.size + 1 >= MAX_PLAYERS) {
          send(ws, { t: "full" }); safeClose(ws, 1000, "Room full"); return;
        }
        const id = `${Date.now().toString(36)}-${randomInt(0x1000000).toString(36)}`;
        room.clients.add(ws);
        peers.set(ws, { role: "client", code, id });
        send(ws, { t: "joined", code });
        send(room.host, { t: "peer", id });
        return;
      }
      safeClose(ws);
      return;
    }

    const room = rooms.get(peer.code);
    if (!room) { safeClose(ws, 1001, "Room closed"); return; }

    if (peer.role === "client") {
      // Clients can only send game/lobby messages to their room host.
      if (msg.t) return;
      send(room.host, { t: "from", id: peer.id, d: msg });
      return;
    }

    // Host can broadcast to all clients or send to one client.
    if (msg.t === "all" && msg.d && typeof msg.d === "object") {
      for (const client of room.clients) send(client, { t: "msg", d: msg.d });
    } else if (msg.t === "to" && typeof msg.id === "string" && msg.d && typeof msg.d === "object") {
      for (const client of room.clients) {
        const target = peers.get(client);
        if (target && target.id === msg.id) {
          send(client, { t: "msg", d: msg.d });
          break;
        }
      }
    }
  });

  ws.on("close", () => removePeer(ws));
  ws.on("error", () => removePeer(ws));
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);
wss.on("connection", (ws) => {
  ws.isAlive = true;
  ws.on("pong", () => { ws.isAlive = true; });
});
wss.on("close", () => clearInterval(heartbeat));

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Bone Crypt multiplayer server listening on port ${PORT}`);
});
