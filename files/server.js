const express  = require('express');
const http     = require('http');
const { Server } = require('socket.io');
const { ExpressPeerServer } = require('peer');
const path     = require('path');

const app    = express();
const server = http.createServer(app);

const ALLOWED_ORIGIN = process.env.FRONTEND_URL || '*';

const io = new Server(server, {
  cors: { origin: ALLOWED_ORIGIN, methods: ['GET', 'POST'] }
});

app.use((req, res, next) => {
  if (process.env.NODE_ENV === 'production' && req.headers['x-forwarded-proto'] !== 'https') {
    return res.redirect(301, 'https://' + req.headers.host + req.url);
  }
  next();
});

app.use(express.static(path.join(__dirname, 'public')));

const peerServer = ExpressPeerServer(server, { debug: false, path: '/' });
app.use('/peerjs', peerServer);

const waitingQueue = { video: [], text: [] };
let onlineCount = 0;

const ADJECTIVES = ['Swift','Bold','Calm','Bright','Keen','Brave','Wise','Free','Cool','Sharp','Quiet','Wild'];
const NOUNS      = ['Fox','Star','Wave','Spark','Cloud','Wind','Rain','Moon','Stone','River','Hawk','Tide'];

function makeHandle() {
  const a = ADJECTIVES[Math.floor(Math.random() * ADJECTIVES.length)];
  const n = NOUNS[Math.floor(Math.random() * NOUNS.length)];
  return `${a}${n}${Math.floor(Math.random() * 90) + 10}`;
}

function broadcastUsers() {
  const handles = [];
  for (const [, s] of io.sockets.sockets) {
    if (s.data.handle) handles.push(s.data.handle);
  }
  io.emit('users-list', handles.slice(0, 50));
}

function disconnectPartner(socket) {
  if (!socket.data.partner) return;
  io.to(socket.data.partner).emit('peer-disconnected');
  const partner = io.sockets.sockets.get(socket.data.partner);
  if (partner) partner.data.partner = null;
  socket.data.partner = null;
}

io.on('connection', (socket) => {
  onlineCount++;
  socket.data.partner = null;
  socket.data.handle  = makeHandle();

  socket.emit('online-count', onlineCount);
  socket.broadcast.emit('online-count', onlineCount);
  broadcastUsers();

  console.log(`[+] ${socket.data.handle} — ${onlineCount} online`);

  let msgCount = 0;
  const msgReset = setInterval(() => { msgCount = 0; }, 5000);

  socket.on('get-count', () => socket.emit('online-count', onlineCount));

  socket.on('find-match', ({ mode = 'video', interests = [], peerId }) => {
    socket.data.peerId    = peerId;
    socket.data.mode      = mode;
    socket.data.interests = interests;

    if (socket.data.partner) disconnectPartner(socket);

    const queue = waitingQueue[mode] || waitingQueue.video;

    let matchIdx = interests.length > 0
      ? queue.findIndex(w => w.interests.some(i => interests.includes(i)))
      : -1;

    if (matchIdx === -1) matchIdx = queue.findIndex(w => w.socketId !== socket.id);

    if (matchIdx !== -1) {
      const match = queue.splice(matchIdx, 1)[0];
      const partnerSocket = io.sockets.sockets.get(match.socketId);
      if (!partnerSocket) { socket.emit('find-match', { mode, interests, peerId }); return; }

      socket.data.partner        = match.socketId;
      partnerSocket.data.partner = socket.id;

      const room = `room:${socket.id}:${match.socketId}`;
      socket.join(room);
      partnerSocket.join(room);
      socket.data.room        = room;
      partnerSocket.data.room = room;

      socket.emit('matched', { peerId: match.peerId, partnerHandle: match.handle, initiator: true });
      partnerSocket.emit('matched', { peerId, partnerHandle: socket.data.handle, initiator: false });

      console.log(`[match] ${socket.data.handle} <-> ${match.handle}`);
    } else {
      if (!queue.find(w => w.socketId === socket.id)) {
        queue.push({ socketId: socket.id, peerId, mode, interests, handle: socket.data.handle });
      }
    }
  });

  socket.on('chat-message', ({ text }) => {
    if (!socket.data.partner || ++msgCount > 20) return;
    const p = io.sockets.sockets.get(socket.data.partner);
    if (p) p.emit('chat-message', { text: String(text).slice(0, 500) });
  });

  socket.on('typing',      () => { if (socket.data.partner) io.to(socket.data.partner).emit('typing'); });
  socket.on('stop-typing', () => { if (socket.data.partner) io.to(socket.data.partner).emit('stop-typing'); });

  socket.on('report', () => {
    console.log(`[report] ${socket.data.handle} reported their partner`);
  });

  socket.on('disconnect', () => {
    clearInterval(msgReset);
    onlineCount = Math.max(0, onlineCount - 1);
    socket.broadcast.emit('online-count', onlineCount);
    console.log(`[-] ${socket.data.handle} — ${onlineCount} online`);
    disconnectPartner(socket);
    for (const q of Object.values(waitingQueue)) {
      const i = q.findIndex(w => w.socketId === socket.id);
      if (i !== -1) q.splice(i, 1);
    }
    broadcastUsers();
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`Girbegle on http://localhost:${PORT}`));