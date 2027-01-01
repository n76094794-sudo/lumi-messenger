'use strict';

const express = require('express');
const http = require('http');
const path = require('path');
const fs = require('fs');
const crypto = require('crypto');
const { Server } = require('socket.io');

const PORT = Number(process.env.PORT || 3000);
const HOST = process.env.HOST || '0.0.0.0';
const DATA_DIR = path.join(__dirname, 'data');
const DATA_FILE = path.join(DATA_DIR, 'database.json');
const ADMIN_USERNAME = (process.env.ADMIN_USERNAME || 'testt').toLowerCase();
const STARTING_STARS = 100;
const MAX_MESSAGE_LENGTH = 1000;

const GIFTS = {
  rose:   { id: 'rose',   name: 'Роза',       emoji: '🌹', cost: 15, note: 'Маленький знак внимания', style: 'rose' },
  teddy:  { id: 'teddy',  name: 'Мишка',      emoji: '🧸', cost: 35, note: 'Для тёплого настроения', style: 'teddy' },
  star:   { id: 'star',   name: 'Звезда',     emoji: '⭐', cost: 50, note: 'Пусть всё получится', style: 'star' },
  rocket: { id: 'rocket', name: 'Ракета',     emoji: '🚀', cost: 75, note: 'К новым высотам', style: 'rocket' },
  diamond:{ id: 'diamond',name: 'Алмаз',      emoji: '💎', cost: 120,note: 'Особенный подарок', style: 'diamond' },
  crown:  { id: 'crown',  name: 'Корона',     emoji: '👑', cost: 200,note: 'Для настоящей легенды', style: 'crown' }
};

fs.mkdirSync(DATA_DIR, { recursive: true });
if (!fs.existsSync(DATA_FILE)) {
  fs.writeFileSync(DATA_FILE, JSON.stringify({ users: [], sessions: {}, messages: [] }, null, 2));
}
let db;
try {
  db = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
} catch (error) {
  console.error('Не удалось прочитать data/database.json:', error.message);
  process.exit(1);
}
if (!Array.isArray(db.users)) db.users = [];
if (!db.sessions || typeof db.sessions !== 'object') db.sessions = {};
if (!Array.isArray(db.messages)) db.messages = [];

function saveDb() {
  const tmp = DATA_FILE + '.tmp';
  fs.writeFileSync(tmp, JSON.stringify(db, null, 2));
  fs.renameSync(tmp, DATA_FILE);
}
function id() { return crypto.randomUUID(); }
function now() { return new Date().toISOString(); }
function cleanUser(user) {
  return { id: user.id, username: user.username, role: user.role, stars: user.stars, createdAt: user.createdAt };
}
function getUser(userId) { return db.users.find(u => u.id === userId); }
function getUserByName(username) { return db.users.find(u => u.username.toLowerCase() === username.toLowerCase()); }
function isAdmin(user) { return Boolean(user && user.role === 'admin'); }
function roomForUser(userId) { return `user:${userId}`; }
function emitBalance(user) {
  io.to(roomForUser(user.id)).emit('user:balance', { stars: user.stars });
}

const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: false }, maxHttpBufferSize: 1e6 });

app.use(express.json({ limit: '20kb' }));
app.use(express.static(path.join(__dirname, 'public')));
app.get('/api/health', (_req, res) => res.json({ ok: true, name: 'Lumi Messenger' }));

app.post('/api/register', (req, res) => {
  const raw = typeof req.body?.username === 'string' ? req.body.username.trim() : '';
  if (!/^[a-zA-Z0-9_]{3,20}$/.test(raw)) {
    return res.status(400).json({ error: 'Юзернейм: 3–20 символов, только латинские буквы, цифры и _.' });
  }
  if (getUserByName(raw)) {
    return res.status(409).json({ error: 'Этот юзернейм уже занят. В демо-версии вход доступен на устройстве, где была создана сессия.' });
  }
  const user = {
    id: id(), username: raw, role: raw.toLowerCase() === ADMIN_USERNAME ? 'admin' : 'user',
    stars: STARTING_STARS, createdAt: now()
  };
  const token = crypto.randomBytes(32).toString('hex');
  db.users.push(user);
  db.sessions[token] = user.id;
  saveDb();
  io.emit('user:created', cleanUser(user));
  return res.status(201).json({ token, user: cleanUser(user) });
});

io.use((socket, next) => {
  const token = socket.handshake.auth?.token;
  const userId = token && db.sessions[token];
  const user = userId && getUser(userId);
  if (!user) return next(new Error('Сессия не найдена. Обновите страницу и зарегистрируйтесь снова.'));
  socket.user = user;
  next();
});

const online = new Map();
function isOnline(userId) { return (online.get(userId)?.size || 0) > 0; }
function onlineIds() { return [...online.entries()].filter(([, sockets]) => sockets.size).map(([userId]) => userId); }

io.on('connection', (socket) => {
  const me = socket.user;
  const personalRoom = roomForUser(me.id);
  socket.join(personalRoom);
  if (!online.has(me.id)) online.set(me.id, new Set());
  online.get(me.id).add(socket.id);

  const initialMessages = db.messages
    .filter(m => m.fromUserId === me.id || m.toUserId === me.id)
    .slice(-500);
  socket.emit('app:init', {
    me: cleanUser(me),
    users: db.users.map(cleanUser),
    messages: initialMessages,
    online: onlineIds()
  });
  io.emit('presence:update', { userId: me.id, online: true });

  socket.on('chat:open', (payload, callback) => {
    const peer = getUser(payload?.peerId);
    if (!peer || peer.id === me.id) return callback?.({ error: 'Пользователь не найден.' });
    const history = db.messages.filter(m =>
      (m.fromUserId === me.id && m.toUserId === peer.id) ||
      (m.fromUserId === peer.id && m.toUserId === me.id)
    ).slice(-300);
    callback?.({ history, peer: cleanUser(peer), online: isOnline(peer.id) });
  });

  socket.on('message:send', (payload, callback) => {
    const peer = getUser(payload?.toUserId);
    const text = typeof payload?.text === 'string' ? payload.text.trim() : '';
    if (!peer || peer.id === me.id) return callback?.({ error: 'Выберите собеседника.' });
    if (!text) return callback?.({ error: 'Сообщение пустое.' });
    if (text.length > MAX_MESSAGE_LENGTH) return callback?.({ error: `Максимум ${MAX_MESSAGE_LENGTH} символов.` });
    const message = {
      id: id(), fromUserId: me.id, toUserId: peer.id,
      type: 'text', text, createdAt: now()
    };
    db.messages.push(message);
    saveDb();
    io.to(roomForUser(me.id)).to(roomForUser(peer.id)).emit('message:new', message);
    callback?.({ ok: true, message });
  });

  socket.on('gift:send', (payload, callback) => {
    const peer = getUser(payload?.toUserId);
    const gift = GIFTS[payload?.giftId];
    if (!peer || peer.id === me.id) return callback?.({ error: 'Выберите собеседника.' });
    if (!gift) return callback?.({ error: 'Такого подарка нет в каталоге.' });
    if (me.stars < gift.cost) return callback?.({ error: 'Не хватает звёзд для этого подарка.' });
    me.stars -= gift.cost;
    const message = {
      id: id(), fromUserId: me.id, toUserId: peer.id,
      type: 'gift', gift: { ...gift }, createdAt: now()
    };
    db.messages.push(message);
    saveDb();
    emitBalance(me);
    io.to(roomForUser(me.id)).to(roomForUser(peer.id)).emit('message:new', message);
    callback?.({ ok: true, message, stars: me.stars });
  });

  socket.on('admin:grant', (payload, callback) => {
    if (!isAdmin(me)) return callback?.({ error: 'Недостаточно прав.' });
    const target = getUser(payload?.userId);
    const amount = Number(payload?.amount);
    if (!target) return callback?.({ error: 'Пользователь не найден.' });
    if (!Number.isInteger(amount) || amount < 1 || amount > 10000) return callback?.({ error: 'Можно выдать от 1 до 10 000 звёзд.' });
    target.stars += amount;
    saveDb();
    emitBalance(target);
    io.emit('user:updated', cleanUser(target));
    callback?.({ ok: true, user: cleanUser(target) });
  });

  socket.on('admin:announce', (payload, callback) => {
    if (!isAdmin(me)) return callback?.({ error: 'Недостаточно прав.' });
    const text = typeof payload?.text === 'string' ? payload.text.trim().slice(0, 300) : '';
    if (!text) return callback?.({ error: 'Введите текст объявления.' });
    io.emit('announcement', { text, by: me.username, createdAt: now() });
    callback?.({ ok: true });
  });

  socket.on('disconnect', () => {
    const set = online.get(me.id);
    if (set) {
      set.delete(socket.id);
      if (set.size === 0) {
        online.delete(me.id);
        io.emit('presence:update', { userId: me.id, online: false });
      }
    }
  });
});

server.listen(PORT, HOST, () => {
  console.log(`Lumi Messenger запущен: http://localhost:${PORT}`);
  console.log(`Администратор по умолчанию: ${ADMIN_USERNAME}`);
});
