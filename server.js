// Lightweight low-latency Socket.IO server for JustBall (drop-in replacement for justball-server.onrender.com)
// Deploy in EU-Central / Warsaw / Frankfurt / Finland / Moscow (Railway, Fly.io, VPS) for 15-45 ms ping!
// Protocol matches assets/index.html: host, join, quick, public, echo, m (relay/WebRTC signaling)

const http = require('http');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('JustBall relay OK');
});

const io = new Server(server, {
  cors: { origin: '*' },
  transports: ['websocket'],
  pingInterval: 25000,
  pingTimeout: 45000,
  perMessageDeflate: false, // disable compression to eliminate CPU/latency spikes on small game packets
  maxHttpBufferSize: 1e5,
});

// Disable Nagle's algorithm (TCP_NODELAY) on raw sockets to shave 20-40 ms off every relay packet
server.on('connection', (tcpSocket) => {
  tcpSocket.setNoDelay(true);
});

// Periodic sweep of stale rooms so memory never leaks
setInterval(() => {
  const now = Date.now();
  for (const [code, r] of rooms) {
    if (!io.sockets.sockets.has(r.hostId) || (r.pub && now - r.updatedAt > 300000)) {
      rooms.delete(code);
    }
  }
}, 60000);

// roomCode -> { hostId, guests: Set<socketId>, pub: boolean, updatedAt: number }
const rooms = new Map();
const socketRoom = new Map();

function leaveAll(socket) {
  const code = socketRoom.get(socket.id);
  if (!code) return;
  socketRoom.delete(socket.id);
  const r = rooms.get(code);
  if (!r) return;
  if (r.hostId === socket.id) {
    for (const gid of r.guests) {
      io.to(gid).emit('gone', socket.id);
      socketRoom.delete(gid);
    }
    rooms.delete(code);
  } else if (r.guests.delete(socket.id)) {
    io.to(r.hostId).emit('gone', socket.id);
  }
}

io.on('connection', (socket) => {
  // Fast echo RTT check
  socket.on('echo', (_rtt, cb) => {
    if (typeof cb === 'function') cb(true);
  });

  // Create/claim a room as host
  socket.on('host', (code, cb) => {
    code = String(code || '').trim().toUpperCase().slice(0, 6);
    if (!code) return typeof cb === 'function' && cb(false);
    const existing = rooms.get(code);
    if (existing && existing.hostId !== socket.id && io.sockets.sockets.has(existing.hostId)) {
      return typeof cb === 'function' && cb(false);
    }
    leaveAll(socket);
    rooms.set(code, { hostId: socket.id, guests: new Set(), pub: false, updatedAt: Date.now() });
    socketRoom.set(socket.id, code);
    if (typeof cb === 'function') cb(true);
  });

  // Mark room public for Quick Match
  socket.on('public', () => {
    const code = socketRoom.get(socket.id);
    const r = code && rooms.get(code);
    if (r && r.hostId === socket.id) {
      r.pub = true;
      r.updatedAt = Date.now();
    }
  });

  // Find a public room for Quick Match
  socket.on('quick', (cb) => {
    const now = Date.now();
    for (const [code, r] of rooms) {
      if (!r.pub) continue;
      if (!io.sockets.sockets.has(r.hostId) || now - r.updatedAt > 120000) {
        rooms.delete(code);
        continue;
      }
      if (r.guests.size < 9) {
        return typeof cb === 'function' && cb(code);
      }
    }
    if (typeof cb === 'function') cb(null);
  });

  // Join a room as guest
  socket.on('join', (code, cb) => {
    code = String(code || '').trim().toUpperCase().slice(0, 6);
    const r = rooms.get(code);
    if (!r || !io.sockets.sockets.has(r.hostId) || r.guests.size >= 19) {
      return typeof cb === 'function' && cb(null);
    }
    leaveAll(socket);
    r.guests.add(socket.id);
    socketRoom.set(socket.id, code);
    io.to(r.hostId).emit('peer', socket.id);
    if (typeof cb === 'function') cb(r.hostId);
  });

  // Zero-copy volatile/reliable message relay with backpressure drop to prevent bufferbloat
  socket.on('m', (to, k, d, isVolatile) => {
    const target = io.sockets.sockets.get(to);
    if (!target) return;
    if (isVolatile) {
      const ws = target.conn?.transport?.socket;
      if (ws && ws.bufferedAmount > 16384) return;
      target.volatile.emit('m', socket.id, k, d);
    } else {
      target.emit('m', socket.id, k, d);
    }
  });

  socket.on('disconnect', () => leaveAll(socket));
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`JustBall low-latency server listening on 0.0.0.0:${PORT}`);
});
