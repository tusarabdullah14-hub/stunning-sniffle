/**
 * EUB Stranger - anonymous 1-on-1 text chat
 * European University of Bangladesh
 *
 * Privacy model:
 *  - No accounts, no student ID, no email.
 *  - Chat text lives only in server memory (a room's log) and is deleted
 *    when BOTH people have left the room.
 *  - The only thing written to disk is reports.jsonl, and only when someone
 *    presses "Report stranger" (it contains the recent chat for review).
 */
const express = require('express');
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const os = require('os');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;
const REPORTS_FILE = path.join(__dirname, 'reports.jsonl');
const LOGO_FILE = path.join(__dirname, 'logo.png');
const INDEX_FILE = path.join(__dirname, 'index.html');

const MAX_TEXT = 1000;          // characters per message
const MAX_LOG = 300;            // messages kept per room (memory only)
const RATE_WINDOW_MS = 5000;
const RATE_MAX = 10;            // messages per window

const app = express();
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 1e4, pingInterval: 20000, pingTimeout: 30000 });

app.disable('x-powered-by');

const short = (id) => String(id).slice(0, 6);
const log = (...a) => console.log(new Date().toISOString(), '[EUB Stranger]', ...a);
const logErr = (...a) => console.error(new Date().toISOString(), '[EUB Stranger]', ...a);
process.on('uncaughtException', (e) => logErr('uncaughtException:', e));
process.on('unhandledRejection', (e) => logErr('unhandledRejection:', e));

// Quick diagnostics: open http://YOUR-IP:3000/health on a phone to confirm it can reach the server.
app.get('/health', (req, res) => {
  res.json({ ok: true, online: users.size, waiting: waiting.length, rooms: rooms.size });
});

// ---- Static routes -------------------------------------------------------
app.get('/', (req, res) => res.sendFile(INDEX_FILE));

// logo.png = your cartoon avatar. If the file is missing, a placeholder
// cartoon avatar is served instead so the app still looks right.
const PLACEHOLDER_SVG = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 200 200">
<defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#006837"/><stop offset="1" stop-color="#2563eb"/></linearGradient></defs>
<rect width="200" height="200" fill="#ffffff"/>
<path d="M30 200c0-48 30-70 70-70s70 22 70 70z" fill="url(#g)"/>
<ellipse cx="100" cy="92" rx="48" ry="52" fill="#f6d3b8"/>
<path d="M48 90c-4-46 28-62 56-60 32 2 50 24 48 60-10-22-30-32-52-32s-40 10-52 32z" fill="#1b0b33"/>
<circle cx="80" cy="96" r="7" fill="#1b0b33"/><circle cx="120" cy="96" r="7" fill="#1b0b33"/>
<circle cx="82" cy="94" r="2.4" fill="#fff"/><circle cx="122" cy="94" r="2.4" fill="#fff"/>
<path d="M82 118q18 16 36 0" fill="none" stroke="#1b0b33" stroke-width="4" stroke-linecap="round"/>
<circle cx="68" cy="112" r="6" fill="#ff9ac2" opacity=".55"/><circle cx="132" cy="112" r="6" fill="#ff9ac2" opacity=".55"/>
</svg>`;

app.get(['/logo.png', '/favicon.ico'], (req, res) => {
  fs.access(LOGO_FILE, fs.constants.R_OK, (err) => {
    res.set('Cache-Control', 'no-cache');
    if (err) {
      res.type('image/svg+xml').send(PLACEHOLDER_SVG);
    } else {
      res.sendFile(LOGO_FILE);
    }
  });
});

// ---- In-memory state -----------------------------------------------------
/** users: socket.id -> { socket, room, agreed, blocked:Set, stamps:[] } */
const users = new Map();
/** waiting: array of socket ids looking for a partner */
let waiting = [];
/** rooms: roomId -> { id, members:[idA,idB], log:[], left:Set, reportedBy:Set } */
const rooms = new Map();

function broadcastOnline() {
  io.emit('online', users.size);
}

function compatible(a, b) {
  if (!a || !b || a === b) return false;
  return !a.blocked.has(b.socket.id) && !b.blocked.has(a.socket.id);
}

function removeFromWaiting(id) {
  waiting = waiting.filter((w) => w !== id);
}

function enqueue(user) {
  if (user.room) leaveRoom(user);
  removeFromWaiting(user.socket.id);

  const idx = waiting.findIndex((id) => compatible(user, users.get(id)));
  if (idx === -1) {
    waiting.push(user.socket.id);
    user.socket.emit('searching');
    log('queued', short(user.socket.id), 'waiting =', waiting.length);
    return;
  }
  const partner = users.get(waiting.splice(idx, 1)[0]);
  const id = crypto.randomBytes(8).toString('hex');
  const room = {
    id,
    members: [user.socket.id, partner.socket.id],
    log: [],
    left: new Set(),
    reportedBy: new Set(),
  };
  rooms.set(id, room);
  user.room = id;
  partner.room = id;
  user.socket.emit('matched');
  partner.socket.emit('matched');
  log('matched', short(user.socket.id), '<->', short(partner.socket.id), 'room', id.slice(0, 6));
}

function otherMember(room, id) {
  return room.members.find((m) => m !== id);
}

/** Leave the current room. Chat text is deleted once both people have left. */
function leaveRoom(user) {
  const room = rooms.get(user.room);
  user.room = null;
  if (!room) return;
  const myId = user.socket.id;
  room.left.add(myId);
  const partner = users.get(otherMember(room, myId));
  if (partner && partner.room === room.id) {
    partner.socket.emit('partner_left');
  }
  if (room.left.size >= 2) {
    rooms.delete(room.id); // transcript wiped from memory
  }
}

// ---- Socket handlers -----------------------------------------------------
io.on('connection', (socket) => {
  const user = {
    socket,
    room: null,
    agreed: false,
    blocked: new Set(),
    stamps: [],
  };
  users.set(socket.id, user);
  log('connect', short(socket.id), 'via', socket.conn.transport.name, 'online =', users.size);
  broadcastOnline();
  socket.emit('online', users.size);

  socket.on('join', (payload) => {
    // The client must confirm 18+ and the rules before matching.
    if (!payload || payload.agreed !== true) {
      log('join rejected (rules not accepted)', short(socket.id));
      socket.emit('join_rejected', 'You must confirm you are 18+ and accept the rules first.');
      return;
    }
    user.agreed = true;
    if (user.room) return; // already in a chat
    if (waiting.includes(socket.id)) { socket.emit('searching'); return; }
    log('join', short(socket.id));
    enqueue(user);
  });

  socket.on('message', (payload) => {
    if (!user.room || !payload || typeof payload.text !== 'string') return;
    const room = rooms.get(user.room);
    if (!room) return;
    const partner = users.get(otherMember(room, socket.id));
    if (!partner || partner.room !== room.id) return; // partner already left

    const now = Date.now();
    user.stamps = user.stamps.filter((t) => now - t < RATE_WINDOW_MS);
    if (user.stamps.length >= RATE_MAX) {
      socket.emit('rate_limited');
      return;
    }
    user.stamps.push(now);

    const text = payload.text.replace(/\s+/g, ' ').trim().slice(0, MAX_TEXT);
    if (!text) return;
    const id = String(payload.id || '').slice(0, 40);

    room.log.push({ from: socket.id, text, t: now });
    if (room.log.length > MAX_LOG) room.log.shift();

    partner.socket.emit('message', { id, text, t: now });
  });

  socket.on('typing', (isTyping) => {
    const room = rooms.get(user.room);
    if (!room) return;
    const partner = users.get(otherMember(room, socket.id));
    if (partner && partner.room === room.id) {
      partner.socket.emit('typing', !!isTyping);
    }
  });

  socket.on('seen', (id) => {
    const room = rooms.get(user.room);
    if (!room) return;
    const partner = users.get(otherMember(room, socket.id));
    if (partner && partner.room === room.id) {
      partner.socket.emit('seen', String(id || '').slice(0, 40));
    }
  });

  socket.on('end', () => {
    removeFromWaiting(socket.id);
    leaveRoom(user);
    socket.emit('ended');
  });

  socket.on('next', (payload) => {
    if (payload && payload.agreed === true) user.agreed = true;
    if (!user.agreed) {
      socket.emit('join_rejected', 'You must confirm you are 18+ and accept the rules first.');
      return;
    }
    log('next', short(socket.id));
    leaveRoom(user);
    enqueue(user);
  });

  socket.on('block', () => {
    const room = rooms.get(user.room);
    if (room) {
      user.blocked.add(otherMember(room, socket.id));
    }
    leaveRoom(user);
    socket.emit('blocked');
  });

  socket.on('report', (payload) => {
    // A reporter may report after the stranger has left, as long as the
    // transcript is still in memory (i.e. the reporter is still in the room).
    const room = rooms.get(user.room);
    if (!room || room.reportedBy.has(socket.id)) {
      socket.emit('report_result', { ok: false });
      return;
    }
    room.reportedBy.add(socket.id);
    const reportedId = otherMember(room, socket.id);
    const label = (id) => (id === socket.id ? 'reporter' : 'reported');
    const entry = {
      reportId: crypto.randomBytes(6).toString('hex'),
      time: new Date().toISOString(),
      reason: String((payload && payload.reason) || 'other').slice(0, 60),
      reporterSocket: socket.id,
      reportedSocket: reportedId,
      messages: room.log.map((m) => ({
        who: label(m.from),
        text: m.text,
        at: new Date(m.t).toISOString(),
      })),
    };
    fs.appendFile(REPORTS_FILE, JSON.stringify(entry) + '\n', (err) => {
      if (err) console.error('Failed to write report:', err.message);
      socket.emit('report_result', { ok: !err });
    });
  });

  socket.on('error', (e) => logErr('socket error', short(socket.id), e && e.message));

  socket.on('disconnect', (reason) => {
    log('disconnect', short(socket.id), reason);
    removeFromWaiting(socket.id);
    leaveRoom(user);
    users.delete(socket.id);
    broadcastOnline();
  });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`EUB Stranger running on port ${PORT}`);
  console.log(`  This computer:  http://localhost:${PORT}`);
  const nets = os.networkInterfaces();
  for (const name of Object.keys(nets)) {
    for (const n of nets[name] || []) {
      if (n.family === 'IPv4' && !n.internal) {
        console.log(`  Phones on the same Wi-Fi:  http://${n.address}:${PORT}   (health check: /health)`);
      }
    }
  }
});
