const express = require('express');
const http = require('http');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server);
const KEY = process.env.YOUTUBE_API_KEY || '';
const rooms = new Map(); // เก็บในหน่วยความจำ รีสตาร์ทแล้วหาย
let nextId = 1;

app.get('/', (req, res) => res.sendFile(__dirname + '/index.html'));

app.get('/api/config', (req, res) => res.json({ search: !!KEY }));

app.get('/api/search', async (req, res) => {
  const q = String(req.query.q || '').slice(0, 100);
  if (!KEY || !q) return res.json([]);
  const url = 'https://www.googleapis.com/youtube/v3/search?' + new URLSearchParams({
    part: 'snippet', type: 'video', videoEmbeddable: 'true', maxResults: '10',
    q: q + ' คาราโอเกะ', key: KEY,
  });
  try {
    const r = await fetch(url);
    if (!r.ok) return res.status(502).json({ error: 'ค้นหาไม่ได้ (โควต้าหมดหรือคีย์ผิด)' });
    const data = await r.json();
    res.json(data.items.map(i => ({ videoId: i.id.videoId, title: i.snippet.title })));
  } catch {
    res.status(502).json({ error: 'ค้นหาไม่ได้' });
  }
});

async function titleOf(videoId) {
  try {
    const r = await fetch('https://www.youtube.com/oembed?format=json&url=https://youtu.be/' + videoId,
      { signal: AbortSignal.timeout(4000) });
    if (r.ok) return (await r.json()).title;
  } catch {}
  return 'YouTube ' + videoId;
}

function advance(room) {
  room.current = room.queue.shift() || null;
  room.paused = false;
}

io.on('connection', socket => {
  let code = null;
  const room = () => rooms.get(code);
  const publish = () => { const r = room(); if (r) io.to(code).emit('state', { ...r, timer: undefined }); };
  const leave = () => {
    const c = code;
    if (!c) return;
    socket.leave(c);
    code = null;
    const r = rooms.get(c);
    if (r && !io.sockets.adapter.rooms.get(c)) {
      r.timer = setTimeout(() => rooms.delete(c), 60 * 60 * 1000);
    }
  };

  socket.on('join', (input, reply) => {
    if (typeof reply !== 'function') return;
    const c = String(input || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 8);
    if (c.length < 4) return reply(false);
    leave();
    code = c;
    if (!rooms.has(c)) rooms.set(c, { queue: [], current: null, paused: false });
    clearTimeout(room().timer);
    socket.join(c);
    reply(c);
    publish();
  });

  socket.on('add', async song => {
    const c = code;
    const videoId = String(song?.videoId || '');
    if (!c || !/^[\w-]{11}$/.test(videoId)) return;
    const title = String(song.title || await titleOf(videoId)).slice(0, 150);
    const r = rooms.get(c);
    if (!r || r.queue.length >= 100) return;
    r.queue.push({ id: nextId++, videoId, title, by: String(song.by || '').slice(0, 20) });
    if (!r.current) advance(r);
    io.to(c).emit('state', { ...r, timer: undefined });
  });

  socket.on('remove', id => {
    const r = room(); if (!r) return;
    r.queue = r.queue.filter(s => s.id !== id);
    publish();
  });
  socket.on('top', id => {
    const r = room(); if (!r) return;
    const i = r.queue.findIndex(s => s.id === id);
    if (i > 0) r.queue.unshift(...r.queue.splice(i, 1));
    publish();
  });
  // ส่ง id เพลงมาด้วย กันการข้ามซ้อนเมื่อมีหลายจอหรือกดพร้อมกัน
  socket.on('next', id => {
    const r = room(); if (!r || r.current?.id !== id) return;
    advance(r);
    publish();
  });
  socket.on('toggle', () => {
    const r = room(); if (!r) return;
    r.paused = !r.paused;
    publish();
  });
  socket.on('restart', () => { if (code) io.to(code).emit('restart'); });
  socket.on('disconnect', () => setImmediate(leave));
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log('เปิดที่ http://localhost:' + PORT));
