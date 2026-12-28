const express = require('express');
const http = require('http');
const { Server } = require('socket.io');

const app = express();
app.get('/', (req, res) => res.sendFile(__dirname + '/index.html'));
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 2000 });

let waiting = null;
const reports = new Map();
const banned = new Map();

const ipOf = s => (s.handshake.headers['x-forwarded-for'] || '').split(',').pop().trim() || s.handshake.address;

function leave(s) {
  if (waiting === s) waiting = null;
  const p = s.partner;
  if (p) { s.partner = p.partner = null; p.emit('left'); }
}

io.use((s, next) => next((banned.get(ipOf(s)) || 0) > Date.now() ? new Error('banned') : undefined));

io.on('connection', s => {
  const blocked = new Set();
  s.data.blocked = blocked;
  let times = [];
  io.emit('online', io.engine.clientsCount);

  s.on('find', () => {
    leave(s);
    const w = waiting;
    if (w && w.connected && !blocked.has(ipOf(w)) && !w.data.blocked.has(ipOf(s))) {
      waiting = null;
      s.partner = w; w.partner = s;
      s.emit('matched'); w.emit('matched');
    } else {
      waiting = s;
      s.emit('waiting');
    }
  });

  s.on('msg', text => {
    const now = Date.now();
    times = times.filter(t => now - t < 5000);
    if (!s.partner || typeof text !== 'string' || !text.trim() || times.length >= 8) return;
    times.push(now);
    s.partner.emit('msg', text.slice(0, 500));
  });

  s.on('report', () => {
    if (!s.partner) return;
    const bad = ipOf(s.partner);
    const set = reports.get(bad) || new Set();
    reports.set(bad, set.add(ipOf(s)));
    blocked.add(bad);
    if (set.size >= 3) {
      banned.set(bad, Date.now() + 86400000);
      reports.delete(bad);
      s.partner.disconnect(true);
    }
    leave(s);
  });

  s.on('disconnect', () => { leave(s); io.emit('online', io.engine.clientsCount); });
});

server.listen(process.env.PORT || 3000, () => console.log('Chat chal raha hai'));
io.on('connection', s => {
  s.use(([ev], next) => { if (ev !== 'find' || s.data.gender) next(); });
  s.on('profile', p => {
    const age = (Date.now() - Date.parse(p && p.dob)) / 31557600000;
    if (age >= 18 && age < 100 && ['Male', 'Female'].includes(p.gender)) s.data.gender = p.gender;
  });
  s.on('find', () => {
    if (!s.partner) return;
    s.emit('info', s.partner.data.gender);
    s.partner.emit('info', s.data.gender);
  });
});
io.on('connection', s => {
  s.use((packet, next) => {
    if (packet[0] === 'msg' && typeof packet[1] === 'string') {
      packet[1] = packet[1]
        .replace(/(https?:\/\/|www\.)\S+|\S+\.(com|in|net|org|me)\b\S*/gi, '***')
        .replace(/\p{Nd}(?:[\s.\-()]*\p{Nd}){7,}/gu, '***')
        .replace(/\b(sex|sexy|nude|nudes|fuck|porn|boobs)\b/gi, '***');
    }
    next();
  });
});
