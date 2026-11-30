'use strict';
/*
 * Релей для режима «Суперсерия» игры «Две пятёрки».
 * Сам матч и драфт считает браузер каждого игрока (детерминированно по общему коду комнаты
 * и зафиксированным составам/тактикам) — сервер только сводит двух игроков по коду и
 * хранит состояние комнаты, чтобы второй игрок (и переподключение) видели то же самое.
 */
const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 3000;
const ALPHA = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; // без похожих символов, как в клиенте
const ROOM_IDLE_MS = 30 * 60 * 1000; // комната живёт 30 минут без активности
const MAX_L_BYTES = 8 * 1024; // состав — 11 записей {sq,pi,r}, с запасом

const rooms = new Map(); // code -> room

const server = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({ ok: true, rooms: rooms.size }));
  }
  res.writeHead(404, { 'Content-Type': 'text/plain' });
  res.end('Not found');
});

function newCode() {
  for (let i = 0; i < 2000; i++) {
    let s = '';
    for (let j = 0; j < 5; j++) s += ALPHA[crypto.randomInt(ALPHA.length)];
    if (!rooms.has(s)) return s;
  }
  throw new Error('no free room codes');
}

function createRoom() {
  const code = newCode();
  const room = {
    code,
    slots: { 1: null, 2: null },
    squads: { 1: null, 2: null },
    styles: { 1: 1, 2: 1 },
    pickedGi: { 1: -1, 2: -1 }, // на каком номере матча этот слот последний раз явно выбрал тактику
    gi: 0,
    wins: [0, 0],
    matches: [],
    liveGi: -1,
    liveStyles: null,
    timer: null,
  };
  rooms.set(code, room);
  touch(room);
  return room;
}

function touch(room) {
  clearTimeout(room.timer);
  room.timer = setTimeout(() => rooms.delete(room.code), ROOM_IDLE_MS);
}

function stateFor(room, slot) {
  return {
    t: 'state',
    code: room.code,
    you: slot,
    online: { 1: !!(room.slots[1] && room.slots[1].online), 2: !!(room.slots[2] && room.slots[2].online) },
    squads: room.squads,
    styles: room.styles,
    picked: { 1: room.pickedGi[1] === room.gi, 2: room.pickedGi[2] === room.gi },
    gi: room.gi,
    wins: room.wins,
    matches: room.matches,
    liveGi: room.liveGi,
    liveStyles: room.liveStyles,
  };
}

function broadcast(room) {
  for (const k of [1, 2]) {
    const s = room.slots[k];
    if (s && s.ws && s.ws.readyState === 1) s.ws.send(JSON.stringify(stateFor(room, k)));
  }
  touch(room);
}

function send(ws, obj) {
  if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj));
}

function validL(L) {
  return Array.isArray(L) && L.length === 11 && JSON.stringify(L).length <= MAX_L_BYTES &&
    L.every(x => x === null || (x && Number.isInteger(x.sq) && Number.isInteger(x.pi) && Number.isFinite(x.r)));
}

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 16 * 1024 });

wss.on('connection', ws => {
  ws.isAlive = true;
  ws._ref = null;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', raw => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m.t !== 'string') return;
    try { handle(ws, m); } catch (e) { console.error('handle error', e); }
  });
  ws.on('close', () => {
    const ref = ws._ref;
    if (!ref) return;
    const room = rooms.get(ref.code);
    const s = room && room.slots[ref.slot];
    if (!s || s.ws !== ws) return;
    s.online = false;
    s.ws = null;
    broadcast(room);
  });
});

function handle(ws, m) {
  if (m.t === 'ping') return send(ws, { t: 'pong' });

  if (m.t === 'create') {
    const room = createRoom();
    room.slots[1] = { ws, online: true, token: crypto.randomBytes(8).toString('hex') };
    ws._ref = { code: room.code, slot: 1 };
    send(ws, { t: 'created', code: room.code, slot: 1, token: room.slots[1].token });
    return broadcast(room);
  }

  if (m.t === 'join') {
    const code = String(m.code || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
    const room = rooms.get(code);
    if (!room) return send(ws, { t: 'error', msg: 'Комната с таким кодом не найдена' });
    let slot = null;
    if (!room.slots[2]) slot = 2;
    else if (room.slots[1] && !room.slots[1].online) slot = 1; // хост переподключается с нового устройства/вкладки
    else if (room.slots[2] && !room.slots[2].online) slot = 2;
    else return send(ws, { t: 'error', msg: 'В комнате уже два игрока' });
    room.slots[slot] = { ws, online: true, token: crypto.randomBytes(8).toString('hex') };
    ws._ref = { code: room.code, slot };
    send(ws, { t: 'joined', code: room.code, slot, token: room.slots[slot].token });
    return broadcast(room);
  }

  if (m.t === 'resume') {
    const code = String(m.code || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
    const room = rooms.get(code);
    const slot = m.slot === 1 || m.slot === 2 ? m.slot : null;
    const s = room && slot && room.slots[slot];
    if (!room || !s || s.token !== m.token) return send(ws, { t: 'error', msg: 'Игра не найдена — коду могло истечь время (30 минут без активности)' });
    s.ws = ws; s.online = true;
    ws._ref = { code: room.code, slot };
    send(ws, { t: 'resumed' });
    return broadcast(room);
  }

  const ref = ws._ref;
  if (!ref) return;
  const room = rooms.get(ref.code);
  if (!room) return;
  const me = ref.slot, s = room.slots[me];
  if (!s || s.ws !== ws) return;

  if (m.t === 'squad') {
    if (!validL(m.L)) return;
    room.squads[me] = m.L;
    return broadcast(room);
  }

  if (m.t === 'style') {
    const v = m.style | 0;
    room.styles[me] = v >= 0 && v <= 2 ? v : 1;
    room.pickedGi[me] = room.gi; // явный выбор — засчитывается как готовность играть этот матч
    if (room.squads[1] && room.squads[2] && room.liveGi !== room.gi &&
        room.pickedGi[1] === room.gi && room.pickedGi[2] === room.gi) {
      room.liveGi = room.gi;
      room.liveStyles = { 1: room.styles[1], 2: room.styles[2] };
    }
    return broadcast(room);
  }

  if (m.t === 'result') {
    if (m.gi !== room.gi || room.liveGi !== room.gi) return;
    const ga = Number(m.ga) | 0, gb = Number(m.gb) | 0;
    room.matches[room.gi] = { ga, gb, ot: String(m.ot || '').slice(0, 4) };
    if (ga > gb) room.wins[0]++; else room.wins[1]++;
    room.gi++;
    room.liveGi = -1;
    room.liveStyles = null;
    return broadcast(room);
  }
}

setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 25000);

server.listen(PORT, () => console.log('relay listening on', PORT));
