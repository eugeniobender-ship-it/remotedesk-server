const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 4000;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('RemoteDesk Server OK');
});

const wss = new WebSocketServer({ server });

// rooms: roomId -> { host: ws, viewers: Set }
const rooms = new Map();

function genId() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let id = '';
  for (let i = 0; i < 6; i++) id += chars[Math.floor(Math.random() * chars.length)];
  return id;
}

function safeSend(ws, obj) {
  try {
    if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj));
  } catch (_) {}
}

wss.on('connection', (ws) => {
  ws._role = null;
  ws._room = null;

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }

    switch (msg.type) {

      case 'host-create': {
        let id;
        do { id = genId(); } while (rooms.has(id));
        rooms.set(id, { host: ws, viewers: new Set() });
        ws._role = 'host';
        ws._room = id;
        safeSend(ws, { type: 'room-created', roomId: id });
        console.log(`[+] Room: ${id}`);
        break;
      }

      case 'viewer-join': {
        const id = (msg.roomId || '').toUpperCase().trim();
        const room = rooms.get(id);
        if (!room) { safeSend(ws, { type: 'error', msg: 'Código inválido ou cliente offline' }); return; }
        ws._role = 'viewer';
        ws._room = id;
        room.viewers.add(ws);
        safeSend(ws, { type: 'joined', roomId: id });
        safeSend(room.host, { type: 'viewer-joined' });
        console.log(`[>] Viewer joined ${id}`);
        break;
      }

      case 'offer':
      case 'answer':
      case 'ice-candidate': {
        const room = rooms.get(ws._room);
        if (!room) return;
        if (ws._role === 'host') room.viewers.forEach(v => safeSend(v, msg));
        else safeSend(room.host, msg);
        break;
      }

      case 'control': {
        const room = rooms.get(ws._room);
        if (!room || ws._role !== 'viewer') return;
        safeSend(room.host, msg);
        break;
      }
    }
  });

  ws.on('close', () => {
    const room = rooms.get(ws._room);
    if (!room) return;
    if (ws._role === 'host') {
      room.viewers.forEach(v => safeSend(v, { type: 'host-disconnected' }));
      rooms.delete(ws._room);
      console.log(`[-] Room closed: ${ws._room}`);
    } else {
      room.viewers.delete(ws);
    }
  });

  ws.on('error', () => {});
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`RemoteDesk Server → ws://0.0.0.0:${PORT}`);
});

module.exports = { server, wss };
