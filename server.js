// Relay «Трёх узлов».
// Хост и игроки подключаются по WebSocket, сервер пересылает бинарные пакеты Godot.
// Топология «звезда»: игроки общаются только с хостом (id 1), хост сам раздаёт данные.
//
// Протокол:
//  текст -> {"t":"host","room":"ABCD"?} | {"t":"join","room":"ABCD"}
//  текст <- {"t":"hosted","room","id":1} | {"t":"joined","room","id"} | {"t":"peer_join","id"}
//           {"t":"peer_leave","id"} | {"t":"error","msg"}
//  бинарь игрок -> сервер: [данные]              сервер -> хост:  [from:int32][данные]
//  бинарь хост  -> сервер: [target:int32][данные] сервер -> игрок: [1:int32][данные]
//        target > 0 — одному, 0 — всем, < 0 — всем, кроме -target
import http from 'node:http';
import { WebSocketServer } from 'ws';

const PORT = process.env.PORT || 8080;
const MAX_PLAYERS = 4;
const rooms = new Map(); // code -> { host, clients: Map<id, ws>, nextId }

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end(`Три узла — relay. Комнат: ${rooms.size}\n`);
});

function code() {
  const A = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let c;
  do { c = Array.from({ length: 5 }, () => A[Math.floor(Math.random() * A.length)]).join(''); } while (rooms.has(c));
  return c;
}
const sendJson = (ws, m) => ws.readyState === 1 && ws.send(JSON.stringify(m));
const withFrom = (from, data) => {
  const out = Buffer.allocUnsafe(4 + data.length);
  out.writeInt32LE(from, 0);
  data.copy(out, 4);
  return out;
};

const wss = new WebSocketServer({ server, maxPayload: 1 << 20 });
wss.on('connection', (ws) => {
  ws.alive = true;
  ws.on('pong', () => (ws.alive = true));
  let room = null, id = 0;

  ws.on('message', (data, isBinary) => {
    if (!isBinary) {
      let m; try { m = JSON.parse(data.toString()); } catch { return; }
      if (room) return;
      if (m.t === 'host') {
        let c = String(m.room || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 8);
        if (!c || rooms.has(c)) c = code();
        room = { code: c, host: ws, clients: new Map(), nextId: 2 };
        rooms.set(c, room); id = 1;
        sendJson(ws, { t: 'hosted', room: c, id: 1 });
        console.log(`room ${c} created`);
      } else if (m.t === 'join') {
        const r = rooms.get(String(m.room || '').toUpperCase().trim());
        if (!r) return sendJson(ws, { t: 'error', msg: 'Комната не найдена' });
        if (r.clients.size + 1 >= MAX_PLAYERS) return sendJson(ws, { t: 'error', msg: 'Комната заполнена' });
        room = r;
        const want = Number(m.id);
        id = Number.isInteger(want) && want > 1 && want < 2 ** 31 && !r.clients.has(want) ? want : r.nextId++;
        r.clients.set(id, ws);
        sendJson(ws, { t: 'joined', room: r.code, id });
        sendJson(r.host, { t: 'peer_join', id });
      }
      return;
    }
    if (!room) return;
    if (id === 1) {
      if (data.length < 4) return;
      const target = data.readInt32LE(0);
      const out = withFrom(1, data.subarray(4));
      for (const [cid, c] of room.clients) {
        if (target > 0 ? cid === target : target === 0 || cid !== -target) {
          if (c.readyState === 1) c.send(out);
        }
      }
    } else if (room.host.readyState === 1) {
      room.host.send(withFrom(id, data));
    }
  });

  ws.on('close', () => {
    if (!room) return;
    if (id === 1) {
      for (const c of room.clients.values()) c.close(4000, 'host left');
      rooms.delete(room.code);
      console.log(`room ${room.code} closed`);
    } else {
      room.clients.delete(id);
      sendJson(room.host, { t: 'peer_leave', id });
    }
  });
});

// keepalive: прокси Render рвут молчащие соединения
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, 25000);

server.listen(PORT, () => console.log(`relay on :${PORT}`));
