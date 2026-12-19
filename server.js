// Котяча поляна: сервер кімнат. Без залежностей, потрібен лише Node 18+.
// Роздає index.html і передає повідомлення між гравцями однієї кімнати через WebSocket.
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 8;
const MAX_MESSAGE = 4096;          // байтів на одне повідомлення
const MAX_PER_SECOND = 240;        // повідомлень на секунду від одного гравця
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const ROOM_RE = /^[A-Za-z0-9_-]{1,24}$/;

const rooms = new Map();           // код -> Map(id -> client)

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname === '/' || url.pathname === '/index.html') {
    fs.readFile(path.join(__dirname, 'index.html'), (err, data) => {
      if (err) { res.writeHead(500); res.end('index.html not found'); return; }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(data);
    });
  } else if (url.pathname === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok');
  } else {
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('not found');
  }
});

/* ---------- WebSocket за RFC 6455, лише потрібне ---------- */
function frame(opcode, payload) {
  const body = Buffer.isBuffer(payload) ? payload : Buffer.from(payload);
  const n = body.length;
  let head;
  if (n < 126) head = Buffer.from([0x80 | opcode, n]);
  else if (n < 65536) { head = Buffer.alloc(4); head[0] = 0x80 | opcode; head[1] = 126; head.writeUInt16BE(n, 2); }
  else { head = Buffer.alloc(10); head[0] = 0x80 | opcode; head[1] = 127; head.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([head, body]);
}

function send(client, obj) {
  if (client.socket.destroyed || !client.open) return;
  try { client.socket.write(frame(0x1, JSON.stringify(obj))); } catch (_) { /* гравець пішов */ }
}

function closeClient(client, code) {
  if (!client.open) return;
  client.open = false;
  try {
    const b = Buffer.alloc(2); b.writeUInt16BE(code || 1000, 0);
    client.socket.write(frame(0x8, b));
  } catch (_) {}
  client.socket.end();
  leave(client);
}

function leave(client) {
  const room = rooms.get(client.room);
  if (!room || !room.has(client.id)) return;
  room.delete(client.id);
  for (const other of room.values()) send(other, { t: 'leave', id: client.id });
  if (!room.size) rooms.delete(client.room);
}

function relay(client, msg) {
  const room = rooms.get(client.room);
  if (!room) return;
  const out = Object.assign({}, msg, { from: client.id });
  delete out.to;
  if (typeof msg.to === 'string') {
    const target = room.get(msg.to);
    if (target) send(target, out);
    return;
  }
  for (const other of room.values()) if (other !== client) send(other, out);
}

function onText(client, text) {
  const now = Date.now();
  if (now - client.windowStart > 1000) { client.windowStart = now; client.count = 0; }
  if (++client.count > MAX_PER_SECOND) return;       // зайве мовчки відкидаємо
  let msg;
  try { msg = JSON.parse(text); } catch (_) { return; }
  if (!msg || typeof msg !== 'object' || typeof msg.t !== 'string') return;
  if (msg.t === 'mv') {   // a hop: the first cat to reach a cell keeps it, a later one is sent back
    const col = msg.col, row = msg.row;
    if (!Number.isInteger(col) || !Number.isInteger(row) || col < 0 || col > 9 || row < 0 || row > 5) return;
    // The key is '' for the player's own cat or a bot id such as b3 (bots run on the room's host).
    const key = typeof msg.b === 'string' && /^b\d{1,4}$/.test(msg.b) ? msg.b : '';
    if (key && !client.cells.has(key) && client.cells.size > 9) return;
    const room = rooms.get(client.room);
    const taken = (c, r) => [...room.values()].some(o => [...o.cells].some(([k, cell]) => !(o === client && k === key) && cell.col === c && cell.row === r));
    const mine = client.cells.get(key);
    const far = mine && Math.max(Math.abs(col - mine.col), Math.abs(row - mine.row)) > 1;
    const deny = (c, r) => send(client, key ? { t: 'deny', b: key, col: c, row: r } : { t: 'deny', col: c, row: r });
    if (taken(col, row) || far) {
      if (mine) { deny(mine.col, mine.row); return; }
      // a newcomer whose spawn cell is taken gets the nearest free cell
      for (let d = 1; d < 10; d++) for (let dc = -d; dc <= d; dc++) for (let dr = -d; dr <= d; dr++) {
        const c = col + dc, r = row + dr;
        if (c < 0 || c > 9 || r < 0 || r > 5 || taken(c, r)) continue;
        client.cells.set(key, { col: c, row: r });
        deny(c, r);
        relay(client, key ? { t: 'mv', b: key, col: c, row: r } : { t: 'mv', col: c, row: r });
        return;
      }
      return;
    }
    client.cells.set(key, { col, row });
    relay(client, msg);
    return;
  }
  if (msg.t === 'rmb') { if (typeof msg.b === 'string' && /^b\d{1,4}$/.test(msg.b)) client.cells.delete(msg.b); return; }
  if (msg.t === 'ping') { send(client, { t: 'pong', ts: msg.ts }); return; }
  relay(client, msg);
}

server.on('upgrade', (req, socket) => {
  const url = new URL(req.url, 'http://x');
  const key = req.headers['sec-websocket-key'];
  const code = url.searchParams.get('room') || '';
  if (url.pathname !== '/ws' || !key || !ROOM_RE.test(code)) { socket.destroy(); return; }

  const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n' +
    'Sec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  socket.setNoDelay(true);

  const client = { socket, open: true, room: code, id: crypto.randomBytes(4).toString('hex'), slot: 0,
    cells: new Map(), buf: Buffer.alloc(0), frags: [], windowStart: 0, count: 0, lastSeen: Date.now() };
  socket.on('error', () => closeClient(client));
  socket.on('close', () => { client.open = false; leave(client); });

  let room = rooms.get(code);
  if (!room) { room = new Map(); rooms.set(code, room); }
  if (room.size >= MAX_PLAYERS) { send(client, { t: 'full' }); closeClient(client, 1008); return; }
  const used = new Set([...room.values()].map(c => c.slot));
  while (used.has(client.slot)) client.slot++;
  room.seq = (room.seq || 0) + 1;
  client.order = room.seq;          // join order: the earliest player still here is the room's host
  const peers = [...room.values()].map(c => ({ id: c.id, slot: c.slot, order: c.order }));
  room.set(client.id, client);
  send(client, { t: 'welcome', id: client.id, slot: client.slot, order: client.order, peers, max: MAX_PLAYERS });
  for (const other of room.values()) if (other !== client) send(other, { t: 'join', id: client.id, slot: client.slot, order: client.order });

  socket.on('data', chunk => {
    client.lastSeen = Date.now();
    client.buf = Buffer.concat([client.buf, chunk]);
    for (;;) {
      const b = client.buf;
      if (b.length < 2) return;
      const fin = (b[0] & 0x80) !== 0, op = b[0] & 0x0f, masked = (b[1] & 0x80) !== 0;
      let len = b[1] & 0x7f, off = 2;
      if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (b.length < 10) return; len = Number(b.readBigUInt64BE(2)); off = 10; }
      if (!masked || len > MAX_MESSAGE) { closeClient(client, 1009); return; }
      if (b.length < off + 4 + len) return;
      const mask = b.subarray(off, off + 4);
      const data = Buffer.from(b.subarray(off + 4, off + 4 + len));
      for (let i = 0; i < data.length; i++) data[i] ^= mask[i & 3];
      client.buf = b.subarray(off + 4 + len);
      if (op === 0x8) { closeClient(client, 1000); return; }
      if (op === 0x9) { try { socket.write(frame(0xA, data)); } catch (_) {} continue; }
      if (op === 0xA) continue;
      if (op === 0x1 || op === 0x0) {
        if (op === 0x1) client.frags = [];
        client.frags.push(data);
        if (fin) { const text = Buffer.concat(client.frags).toString('utf8'); client.frags = []; onText(client, text); }
        else if (client.frags.reduce((n, f) => n + f.length, 0) > MAX_MESSAGE) { closeClient(client, 1009); return; }
      }
    }
  });
});

// Пінг кожні 25 с тримає з'єднання живим за проксі, мовчазних відключаємо.
setInterval(() => {
  const now = Date.now();
  for (const room of rooms.values()) {
    for (const c of [...room.values()]) {
      if (now - c.lastSeen > 70000) { closeClient(c, 1001); continue; }
      try { c.socket.write(frame(0x9, Buffer.alloc(0))); } catch (_) {}
    }
  }
}, 25000).unref();

server.listen(PORT, () => console.log('Котяча поляна: http://localhost:' + PORT));
