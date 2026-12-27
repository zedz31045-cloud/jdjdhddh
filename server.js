// وسيط غرف اللعب — جميع الحقوق محفوظة DAFAN / دفان
const http = require('http');
const { WebSocketServer } = require('ws');
const rooms = new Map();
// الأصدقاء: لا قاعدة بيانات، الحساب محفوظ على الهاتف والأيدي مشتق من سره
const users = new Map();
const idOf = s => String(parseInt(require('crypto').createHash('sha256').update(s).digest('hex').slice(0, 8), 16) % 1e8).padStart(8, '0');
const online = u => u && Date.now() - u.seen < 40000;
function social(req, res) {
  let body = '';
  req.setEncoding('utf8');
  req.on('data', d => { body += d; if (body.length > 4096) req.destroy(); });
  req.on('end', () => {
    try {
      const { secret, name, friends, room } = JSON.parse(body);
      if (typeof secret !== 'string' || secret.length < 32 || !Array.isArray(friends)) throw 0;
      const me = idOf(secret);
      const mine = friends.slice(0, 50).map(String);
      users.set(me, { name: String(name).slice(0, 16), friends: mine, room: rooms.has(room) ? room : '', seen: Date.now() });
      const out = { friends: {}, requests: [] };
      for (const [id, u] of users) {
        if (!online(u) || !u.friends.includes(me)) continue;
        if (mine.includes(id)) out.friends[id] = { name: u.name, room: u.room };
        else out.requests.push({ id, name: u.name });
      }
      res.end(JSON.stringify(out));
    } catch { res.statusCode = 400; res.end(); }
  });
}
const server = http.createServer((q, r) => (q.method === 'POST' && q.url === '/social' ? social(q, r) : r.end('ok')));
const wss = new WebSocketServer({ server, maxPayload: 1 << 20 });
wss.on('connection', (ws, req) => {
  const url = new URL(req.url, 'http://x');
  ws.alive = true;
  ws.on('pong', () => (ws.alive = true));
  ws.on('error', () => {});
  if (url.pathname === '/host') {
    let code;
    do code = String(1000 + Math.floor(Math.random() * 9000)); while (rooms.has(code));
    const room = { host: ws, peers: new Map(), next: 2, open: url.searchParams.has('public') };
    rooms.set(code, room);
    ws.send('room ' + code);
    ws.on('message', (data, binary) => {
      if (!binary) {
        const [cmd, id] = String(data).split(' ');
        if (cmd === 'kick') room.peers.get(Number(id))?.close();
        return;
      }
      if (data.length < 4) return;
      const to = data.readInt32LE(0);
      for (const [id, peer] of room.peers)
        if (to === 0 || to === id || (to < 0 && id !== -to)) peer.send(data.subarray(4));
    });
    ws.on('close', () => { rooms.delete(code); room.peers.forEach(p => p.close()); });
  } else {
    const want = url.searchParams.get('room');
    const room = want === 'auto' ? [...rooms.values()].find(r => r.open && r.peers.size < 15) : rooms.get(want);
    if (!room || room.peers.size >= 15) return ws.close();
    const id = room.next++;
    room.peers.set(id, ws);
    ws.send('id ' + id);
    room.host.send('join ' + id);
    ws.on('message', (data, binary) => {
      if (!binary) return;
      const head = Buffer.alloc(4);
      head.writeInt32LE(id);
      room.host.send(Buffer.concat([head, data]));
    });
    ws.on('close', () => {
      room.peers.delete(id);
      if (room.host.readyState === 1) room.host.send('leave ' + id);
    });
  }
});
setInterval(() => {
  for (const [id, u] of users) if (!online(u)) users.delete(id);
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, 60000);
server.listen(process.env.PORT || 8080);
