// Wizardo online server.
//
// The host's device runs the game itself. This server only does three things:
//   1. gives each game a 4-letter room code
//   2. lets up to 8 players into a room
//   3. passes messages between the host and everybody else
//
// If index.html sits next to this file, the server also shows the game at its own address.

const http = require('http');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const { WebSocketServer } = require('ws');

// ---------- settings ----------
const PORT = process.env.PORT || 3000; // hosting companies choose the port and pass it in here
const MAX_PLAYERS = 8;                 // players in one room, counting the host
const MAX_ROOMS = 100;                 // games going on at once
const CHECK_EVERY = 10000;             // how often to check that each player is still there (ms)
const MAX_WAITING = 4 * 1024 * 1024;   // a player this many bytes behind is cut off, and their game rejoins by itself

// ---------- web page ----------
const PAGE = path.join(__dirname, 'index.html');
let page = null;
try { page = zlib.gzipSync(fs.readFileSync(PAGE)); } catch (e) { /* no index.html here: that is fine */ }

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (page && (url === '/' || url === '/index.html')) {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Content-Encoding': 'gzip', 'Cache-Control': 'no-cache' });
    res.end(page);
  } else if (url === '/' || url === '/health') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('Wizardo server is running. Games: ' + rooms.size);
  } else {
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('Not found');
  }
});

// ---------- rooms ----------
const rooms = new Map(); // code -> { code, host, players: Map(id -> connection), nextId }
const LETTERS = 'ABCDEFGHJKLMNPQRSTUVWXYZ'; // no I or O: they look like 1 and 0

function newCode() {
  let code;
  do {
    code = '';
    for (let i = 0; i < 4; i++) code += LETTERS[Math.floor(Math.random() * LETTERS.length)];
  } while (rooms.has(code));
  return code;
}

function sendText(ws, text) {
  if (!ws || ws.readyState !== 1) return;
  if (ws.bufferedAmount > MAX_WAITING) { ws.terminate(); return; }
  ws.send(text);
}
const send = (ws, message) => sendText(ws, JSON.stringify(message));

function hostRoom(ws) {
  if (rooms.size >= MAX_ROOMS) { send(ws, { t: 'full' }); return; }
  const room = { code: newCode(), host: ws, players: new Map(), nextId: 1 };
  rooms.set(room.code, room);
  ws.room = room;
  ws.isHost = true;
  send(ws, { t: 'hosted', code: room.code });
  console.log(room.code, 'opened');
}

function joinRoom(ws, code) {
  const room = rooms.get(String(code || '').trim().toUpperCase());
  if (!room) { send(ws, { t: 'nocode' }); return; }
  if (room.players.size + 1 >= MAX_PLAYERS) { send(ws, { t: 'full' }); return; }
  ws.room = room;
  ws.id = room.nextId++;
  room.players.set(ws.id, ws);
  send(room.host, { t: 'peer', id: ws.id }); // the host must hear of them before their first message
  send(ws, { t: 'joined', code: room.code });
  console.log(room.code, 'players:', room.players.size + 1);
}

function leave(ws) {
  const room = ws.room;
  if (!room) return;
  ws.room = null;
  if (ws.isHost) {
    // the game lived on the host's device, so it ends with them
    rooms.delete(room.code);
    for (const player of room.players.values()) {
      player.room = null;
      send(player, { t: 'hostgone' });
      player.close();
    }
    console.log(room.code, 'closed');
  } else {
    room.players.delete(ws.id);
    send(room.host, { t: 'left', id: ws.id });
    console.log(room.code, 'players:', room.players.size + 1);
  }
}

// ---------- messages ----------
function onMessage(ws, raw) {
  let m;
  try { m = JSON.parse(raw); } catch (e) { return; }
  if (!m || typeof m !== 'object') return;

  // not in a room yet: they can only open one or join one
  if (!ws.room) {
    if (m.t === 'host') hostRoom(ws);
    else if (m.t === 'join') joinRoom(ws, m.code);
    return;
  }

  if (ws.isHost) {
    if (m.t === 'to') send(ws.room.players.get(m.id), { t: 'msg', d: m.d });
    else if (m.t === 'all') {
      const text = JSON.stringify({ t: 'msg', d: m.d });
      for (const player of ws.room.players.values()) sendText(player, text);
    }
  } else {
    send(ws.room.host, { t: 'from', id: ws.id, d: m }); // players only ever talk to the host
  }
}

// ---------- connections ----------
const wss = new WebSocketServer({
  server,
  maxPayload: 1024 * 1024,
  perMessageDeflate: { threshold: 256, zlibDeflateOptions: { level: 1 } }, // squeezes messages, saves a lot of data
});

wss.on('connection', ws => {
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', raw => { ws.alive = true; onMessage(ws, raw); });
  ws.on('close', () => leave(ws));
  ws.on('error', () => {}); // 'close' always follows
});

// a phone that loses signal does not say goodbye: whoever stops answering is let go
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, CHECK_EVERY);

server.listen(PORT, '0.0.0.0', () => console.log('Wizardo server is running on port ' + PORT));
