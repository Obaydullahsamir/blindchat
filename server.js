const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');

const app = express();
app.set('trust proxy', 1);
const server = http.createServer(app);
const io = new Server(server);

app.use(express.static(path.join(__dirname, 'public')));

let waitingUser = null;
const partners = new Map();
const RECONNECT_GRACE_MS = 12000;
const pendingDisconnects = new Map();

const bannedPatterns = [
  /\b(sex|nude|nudes|nudity|naked|porn|xxx|nsfw|boobs|dick|pussy|fuck|fucking|bluejob)\b/i,
  /(send\s*nudes?|nude\s*(pic|pics|photo|video)|chudachudi|chudani|chuda|magi|khanki|bessha)/i,
  /(নুড|ন্যুড|সেক্স|পর্ন|নগ্ন|অশ্লীল|চুদ|মাদারচোদ|খানকি|রেন্ডি)/i
];

function containsAdultContent(text) {
  const normalized = text
    .toLowerCase()
    .replace(/[^a-z\u0980-\u09ff\s]/gi, ' ')
    .replace(/\s+/g, ' ')
    .trim();

  return (
    bannedPatterns.some((pattern) => pattern.test(text)) ||
    bannedPatterns.some((pattern) => pattern.test(normalized))
  );
}

const BAN_DURATION_MS = 30 * 60 * 1000;
const SPAM_WINDOW_MS = 10 * 1000;
const MAX_MESSAGES_IN_WINDOW = 6;
const DUPLICATE_LIMIT = 3;
const NEXT_COOLDOWN_MS = 1500;

const bannedIps = new Map();
const ADMIN_TOKEN = process.env.ADMIN_TOKEN || '';

function isAdminAuthorized(req) {
  if (!ADMIN_TOKEN) return false;
  const authHeader = req.headers.authorization || '';
  const bearerToken = authHeader.startsWith('Bearer ') ? authHeader.slice(7).trim() : '';
  const headerToken = String(req.headers['x-admin-token'] || '').trim();
  const token = bearerToken || headerToken;
  return token === ADMIN_TOKEN;
}
const messageHistory = new Map();
const lastNextAt = new Map();

function getClientIp(socket) {
  const forwarded = socket.handshake.headers['x-forwarded-for'];
  if (typeof forwarded === 'string' && forwarded.trim()) {
    return forwarded.split(',')[0].trim();
  }
  return socket.handshake.address || socket.id;
}

function getBanRemainingMinutes(ip) {
  const banUntil = bannedIps.get(ip);
  if (!banUntil) return 0;
  const remainingMs = banUntil - Date.now();
  if (remainingMs <= 0) {
    bannedIps.delete(ip);
    return 0;
  }
  return Math.ceil(remainingMs / 60000);
}

function banIp(ip) {
  bannedIps.set(ip, Date.now() + BAN_DURATION_MS);
  messageHistory.delete(ip);
}

function recordAndCheckSpam(ip, cleanMsg) {
  const now = Date.now();
  const normalizedMsg = cleanMsg.toLowerCase().replace(/\s+/g, ' ');
  const entry = messageHistory.get(ip) || { timestamps: [], lastMsg: '', dupCount: 0 };

  entry.timestamps = entry.timestamps.filter((t) => now - t <= SPAM_WINDOW_MS);
  entry.timestamps.push(now);

  if (entry.lastMsg === normalizedMsg) {
    entry.dupCount += 1;
  } else {
    entry.lastMsg = normalizedMsg;
    entry.dupCount = 1;
  }

  messageHistory.set(ip, entry);

  if (entry.timestamps.length > MAX_MESSAGES_IN_WINDOW || entry.dupCount >= DUPLICATE_LIMIT) {
    banIp(ip);
    return true;
  }
  return false;
}

setInterval(() => {
  const now = Date.now();

  for (const [ip, banUntil] of bannedIps.entries()) {
    if (banUntil <= now) {
      bannedIps.delete(ip);
    }
  }

  for (const [ip, entry] of messageHistory.entries()) {
    entry.timestamps = entry.timestamps.filter((t) => now - t <= SPAM_WINDOW_MS);
    if (entry.timestamps.length === 0) {
      messageHistory.delete(ip);
    }
  }

  for (const [id, ts] of lastNextAt.entries()) {
    if (now - ts > 60 * 1000) {
      lastNextAt.delete(id);
    }
  }
}, 5 * 60 * 1000).unref();

io.on('connection', (socket) => {
  const clientIp = getClientIp(socket);
  const remainingMin = getBanRemainingMinutes(clientIp);
  if (remainingMin > 0) {
    socket.emit('status', `স্প্যামের কারণে আপনি আরও ${remainingMin} মিনিট ব্যান আছেন।`);
    socket.disconnect(true);
    return;
  }

  pairUser(socket);

  socket.on('chat message', (msg) => {
    const partnerId = partners.get(socket.id);
    if (!partnerId || typeof msg !== 'string') return;

    const cleanMsg = msg.trim().slice(0, 1000);
    if (!cleanMsg) return;

    const banMin = getBanRemainingMinutes(clientIp);
    if (banMin > 0) {
      socket.emit('status', `স্প্যামের কারণে আপনি আরও ${banMin} মিনিট ব্যান আছেন।`);
      socket.disconnect(true);
      return;
    }

    const isSpam = recordAndCheckSpam(clientIp, cleanMsg);
    const isAdult = containsAdultContent(cleanMsg);

    if (isSpam) {
      socket.emit('status', 'স্প্যাম শনাক্ত হয়েছে! আপনি ৩০ মিনিটের জন্য ব্যান হয়েছেন।');
      disconnectPartner(socket);
      socket.disconnect(true);
      return;
    }

    if (isAdult) {
      socket.emit('status', 'অ্যাডাল্ট বা অশ্লীল ভাষা ব্যবহার নিষিদ্ধ।');
      return;
    }

    io.to(partnerId).emit('chat message', cleanMsg);
  });

  socket.on('next', () => {
    const now = Date.now();
    const prev = lastNextAt.get(socket.id) || 0;
    if (now - prev < NEXT_COOLDOWN_MS) return;
    lastNextAt.set(socket.id, now);

    if (waitingUser && waitingUser.id === socket.id) {
      waitingUser = null;
    }
    disconnectPartner(socket);
    pairUser(socket);
  });

  socket.on('typing', (isTyping) => {
    const partnerId = partners.get(socket.id);
    if (partnerId) {
      io.to(partnerId).emit('typing', Boolean(isTyping));
    }
  });

 socket.on('disconnect', () => {
  lastNextAt.delete(socket.id);
  if (waitingUser && waitingUser.id === socket.id) {
    waitingUser = null;
  }

  const partnerId = partners.get(socket.id);
  if (!partnerId) return;

  partners.delete(socket.id);
  partners.delete(partnerId);
  io.to(partnerId).emit('partner reconnecting', { graceMs: RECONNECT_GRACE_MS });

  const timeout = setTimeout(() => {
    pendingDisconnects.delete(socket.id);
    io.to(partnerId).emit('partner left');
  }, RECONNECT_GRACE_MS);

  pendingDisconnects.set(socket.id, { partnerId, timeout });
});
socket.on('resume session', ({ prevSocketId } = {}) => {
  const entry = pendingDisconnects.get(prevSocketId);
  if (!entry) {
    socket.emit('resume failed');
    return;
  }

  clearTimeout(entry.timeout);
  pendingDisconnects.delete(prevSocketId);

  const partnerId = entry.partnerId;
  partners.set(socket.id, partnerId);
  partners.set(partnerId, socket.id);

  io.to(partnerId).emit('partner reconnected');
  socket.emit('resume ok', { socketId: socket.id });
});

});
function pairUser(socket) {
  if (waitingUser && waitingUser.id === socket.id) {
    return;
  }

  if (waitingUser && !waitingUser.connected) {
    waitingUser = null;
  }

  if (waitingUser && waitingUser.id !== socket.id && waitingUser.connected) {
    const partner = waitingUser;
    waitingUser = null;

    partners.set(socket.id, partner.id);
    partners.set(partner.id, socket.id);

    socket.emit('status', 'একজন অপরিচিত মানুষের সাথে যুক্ত হয়েছেন। কথা বলুন!');
    partner.emit('status', 'একজন অপরিচিত মানুষের সাথে যুক্ত হয়েছেন। কথা বলুন!');
  } else {
    waitingUser = socket;
    socket.emit('status', 'অন্য কাউকে খোঁজা হচ্ছে...');
  }
}

function disconnectPartner(socket) {
  const partnerId = partners.get(socket.id);
  if (partnerId) {
    partners.delete(socket.id);
    partners.delete(partnerId);
    io.to(partnerId).emit('partner left');
  }
}

app.get('/admin/bans', (req, res) => {
  if (!isAdminAuthorized(req)) {
    return res.status(401).json({ error: 'Unauthorized' });
  }
  const now = Date.now();
  const list = [];
  for (const [ip, banUntil] of bannedIps.entries()) {
    const remainingMs = banUntil - now;
    if (remainingMs <= 0) {
      bannedIps.delete(ip);
      continue;
    }
    list.push({
      ip,
      remainingMinutes: Math.ceil(remainingMs / 60000),
      banUntil
    });
  }
  res.json({ bans: list });
});

app.post('/admin/unblock', express.json(), (req, res) => {
  if (!isAdminAuthorized(req)) {
    return res.status(401).json({ error: 'Unauthorized' });
  }
  const ip = String(
    (req.body && req.body.ip) || req.query.ip || req.headers['x-unblock-ip'] || ''
  ).trim();
  if (!ip) {
    return res.status(400).json({ error: 'IP required' });
  }
  const existed = bannedIps.delete(ip);
  messageHistory.delete(ip);
  res.json({ ok: true, unblocked: existed, ip });
});
const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`BlindChat running at http://localhost:${PORT}`);
});