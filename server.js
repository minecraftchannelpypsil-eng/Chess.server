// Сервер: матчмейкінг, ігри онлайн, годинник і рейтинг ELO
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');
const { Chess } = require('chess.js');

const PORT = process.env.PORT || 8080;
const DB = path.join(__dirname, 'users.json');
const MODES = { bullet: { t: 60, inc: 0 }, blitz: { t: 180, inc: 2 }, rapid: { t: 600, inc: 0 } };
const K = 32; // коефіцієнт ELO

let users = fs.existsSync(DB) ? JSON.parse(fs.readFileSync(DB, 'utf8')) : {};
const save = () => fs.writeFileSync(DB, JSON.stringify(users));
const queues = { bullet: [], blitz: [], rapid: [] };
const sockets = new Map(); // playerId -> ws
const ids = new Map();     // ws -> playerId
const games = new Map();   // playerId -> game

const send = (ws, msg) => ws && ws.readyState === 1 && ws.send(JSON.stringify(msg));
const colorOf = (g, pid) => (g.players.w === pid ? 'w' : 'b');
const removeFromQueues = pid => Object.values(queues).forEach(q => { const i = q.indexOf(pid); if (i >= 0) q.splice(i, 1); });

function getUser(id, name) {
  if (!users[id]) users[id] = { name: 'Гравець', ratings: { bullet: 1200, blitz: 1200, rapid: 1200 }, games: 0, wins: 0, losses: 0, draws: 0 };
  if (name) users[id].name = String(name).slice(0, 16);
  return users[id];
}

// Підбір суперника: гравець із найближчим рейтингом у черзі
function matchmake(pid, mode) {
  removeFromQueues(pid);
  const q = queues[mode], me = getUser(pid).ratings[mode];
  let best = -1, diff = Infinity;
  q.forEach((o, i) => { const d = Math.abs(getUser(o).ratings[mode] - me); if (d < diff) { diff = d; best = i; } });
  if (best < 0) { q.push(pid); return send(sockets.get(pid), { type: 'queued' }); }
  const [opp] = q.splice(best, 1);
  startGame(pid, opp, mode);
}

function startGame(a, b, mode) {
  const [w, bl] = Math.random() < 0.5 ? [a, b] : [b, a];
  const t = MODES[mode].t * 1000;
  const g = { mode, chess: new Chess(), players: { w, b: bl }, clock: { w: t, b: t }, turnStart: Date.now(), timer: null, last: null };
  games.set(a, g); games.set(b, g);
  broadcast(g); armTimer(g);
}

function broadcast(g) {
  const legal = {};
  for (const m of g.chess.moves({ verbose: true })) (legal[m.from] ||= []).push(m.to);
  const turn = g.chess.turn(), check = g.chess.inCheck() ? turn : null;
  for (const c of ['w', 'b']) {
    const opp = getUser(g.players[c === 'w' ? 'b' : 'w']);
    send(sockets.get(g.players[c]), {
      type: 'state', you: c, fen: g.chess.fen(), turn, check, last: g.last, clock: { ...g.clock, [turn]: g.clock[turn] - (Date.now() - g.turnStart) },
      legal: c === turn ? legal : {}, opp: { name: opp.name, rating: opp.ratings[g.mode], country: opp.country, avatar: opp.avatar }
    });
  }
}

// Прапорець часу для гравця, який зараз ходить
function armTimer(g) {
  clearTimeout(g.timer);
  const side = g.chess.turn();
  g.timer = setTimeout(() => finish(g, side === 'w' ? 'b' : 'w', 'час вичерпано'), g.clock[side]);
}

function onMove(ws, pid, m) {
  const g = games.get(pid);
  if (!g || g.chess.turn() !== colorOf(g, pid)) return;
  let mv;
  try { mv = g.chess.move({ from: m.from, to: m.to, promotion: 'q' }); }
  catch { return send(ws, { type: 'error', message: 'Невірний хід' }); }
  const now = Date.now();
  g.clock[mv.color] = g.clock[mv.color] - (now - g.turnStart) + MODES[g.mode].inc * 1000;
  g.turnStart = now;
  g.last = { from: mv.from, to: mv.to };
  broadcast(g);
  if (g.chess.isGameOver()) {
    const mate = g.chess.isCheckmate();
    return finish(g, mate ? mv.color : null, mate ? 'мат' : 'пат або нічия');
  }
  armTimer(g);
}

// Завершення партії: ELO, статистика, повідомлення гравцям
function finish(g, winner, reason) {
  clearTimeout(g.timer);
  const U = { w: getUser(g.players.w), b: getUser(g.players.b) };
  const s = winner === 'w' ? 1 : winner === 'b' ? 0 : 0.5;
  const expected = 1 / (1 + 10 ** ((U.b.ratings[g.mode] - U.w.ratings[g.mode]) / 400));
  const d = Math.round(K * (s - expected));
  U.w.ratings[g.mode] += d; U.b.ratings[g.mode] -= d;
  for (const c of ['w', 'b']) {
    const r = c === 'w' ? s : 1 - s;
    U[c].games++;
    if (r === 1) U[c].wins++; else if (r === 0) U[c].losses++; else U[c].draws++;
  }
  save();
  for (const c of ['w', 'b']) {
    const pid = g.players[c];
    games.delete(pid);
    send(sockets.get(pid), { type: 'over', you: c, winner, reason, change: c === 'w' ? d : -d, user: U[c] });
  }
}

const server = http.createServer((req, res) => res.end('Chess server OK'));
const wss = new WebSocketServer({ server });

wss.on('connection', ws => {
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.type === 'hello') {
      ids.set(ws, m.id); sockets.set(m.id, ws);
      const u = getUser(m.id, m.name);
      if (/^([A-Z]{2})?$/.test(m.country)) u.country = m.country;
      if (typeof m.avatar === 'string' && m.avatar.length < 30000 && /^(data:image\/jpeg;base64,[A-Za-z0-9+/=]+)?$/.test(m.avatar)) u.avatar = m.avatar;
      save();
      send(ws, { type: 'profile', user: u });
      const g = games.get(m.id); if (g) broadcast(g); // повернення в активну гру
      return;
    }
    const pid = ids.get(ws);
    if (!pid) return;
    if (m.type === 'queue' && MODES[m.mode] && !games.has(pid)) matchmake(pid, m.mode);
    if (m.type === 'cancel') removeFromQueues(pid);
    if (m.type === 'move') onMove(ws, pid, m);
    if (m.type === 'resign' && games.has(pid)) { const g = games.get(pid); finish(g, colorOf(g, pid) === 'w' ? 'b' : 'w', 'здався'); }
  });

  ws.on('close', () => {
    const pid = ids.get(ws);
    ids.delete(ws);
    if (!pid || sockets.get(pid) !== ws) return;
    sockets.delete(pid);
    removeFromQueues(pid);
    const g = games.get(pid);
    if (g) setTimeout(() => { // 30 с на перепідключення, інакше поразка
      if (games.get(pid) === g && !sockets.has(pid)) finish(g, colorOf(g, pid) === 'w' ? 'b' : 'w', 'відключення');
    }, 30000);
  });
});

server.listen(PORT, () => console.log('Chess server on port', PORT));
