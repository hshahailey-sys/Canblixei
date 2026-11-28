'use strict';
/* Canblixe relay server. No dependencies: Node 18+ only.
   - serves the game (../www) over HTTP
   - /ws : WebSocket for rooms (multiplayer) and the small profile database (accounts, unique usernames)
   Env: PORT (8080), DATA_DIR (./data), WWW_DIR (../www), MAX_CONN (800), MAX_PER_IP (24) */
const http = require('http'), crypto = require('crypto'), fs = require('fs'), path = require('path');
const PORT = +process.env.PORT || 8080;
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const WWW = process.env.WWW_DIR || path.join(__dirname, '..', 'www');
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const MAX_MSG = 16 * 1024, MAX_PRES = 4096, MAX_EMIT = 4096, MAX_ROOM = 64, MAX_CONN = +process.env.MAX_CONN || 800, MAX_PER_IP = +process.env.MAX_PER_IP || 24;   // per-IP cap: raise it if many players share one network
const TOPICS = new Set(['chat', 'mm', 'fx']);
const ROOM_RE = /^[A-Za-z0-9_.:\-]{0,64}$/;
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8', '.json': 'application/json', '.webmanifest': 'application/manifest+json', '.png': 'image/png', '.jpg': 'image/jpeg', '.svg': 'image/svg+xml', '.ico': 'image/x-icon', '.ttf': 'font/ttf' };

/* ---------------- database (profiles + locks), persisted to one JSON file ---------------- */
fs.mkdirSync(DATA_DIR, { recursive: true });
const DB_FILE = path.join(DATA_DIR, 'db.json');
const docs = new Map();            // 'profiles/<uid>' -> object
const skelOwner = new Map();       // username skeleton -> uid
const locks = new Map();           // 'locks/<skel>' -> {holder, exp}
try { const j = JSON.parse(fs.readFileSync(DB_FILE, 'utf8')); Object.keys(j).forEach(k => docs.set(k, j[k])); } catch (e) { /* first run */ }
docs.forEach((d, k) => { if (k.startsWith('profiles/') && d && typeof d.skel === 'string' && !skelOwner.has(d.skel)) skelOwner.set(d.skel, k.slice(9)); });
let saveT = null;
function saveSoon() {
  if (saveT) return;
  saveT = setTimeout(() => {
    saveT = null; const o = {}; docs.forEach((v, k) => { o[k] = v; });
    const tmp = DB_FILE + '.tmp'; try { fs.writeFileSync(tmp, JSON.stringify(o)); fs.renameSync(tmp, DB_FILE); } catch (e) { console.error('db save failed', e.message); }
  }, 400);
}
process.on('SIGTERM', () => { if (saveT) { clearTimeout(saveT); saveT = null; const o = {}; docs.forEach((v, k) => { o[k] = v; }); try { fs.writeFileSync(DB_FILE, JSON.stringify(o)); } catch (e) { /* ignore */ } } process.exit(0); });

const clone = v => JSON.parse(JSON.stringify(v));
const colOf = p => p.slice(0, p.lastIndexOf('/'));
const matches = (d, filters) => filters.every(f => { const v = d[f[0]]; return f[1] === '==' ? v === f[2] : f[1] === '!=' ? v !== f[2] : false; });
const subs = new Set();   // {c, sid, col, filters, ids:Set}
function notifyDoc(path, before, after) {
  const col = colOf(path), id = path.slice(col.length + 1);
  subs.forEach(s => {
    if (s.col !== col) return;
    const was = s.ids.has(id), now = after !== undefined && matches(after, s.filters);
    if (now) { s.ids.add(id); send(s.c, { t: 'dchg', sid: s.sid, type: was ? 'modified' : 'added', id, data: after }); }
    else if (was) { s.ids.delete(id); send(s.c, { t: 'dchg', sid: s.sid, type: 'removed', id }); }
  });
}
function validProfile(uid, d) {
  if (!d || typeof d !== 'object' || Array.isArray(d)) return 'invalid_argument';
  if (typeof d.name !== 'string' || d.name.length < 1 || d.name.length > 20) return 'invalid_argument';
  if (typeof d.skel !== 'string' || d.skel.length < 1 || d.skel.length > 40) return 'invalid_argument';
  if (JSON.stringify(d).length > 4096) return 'invalid_argument';
  const owner = skelOwner.get(d.skel); if (owner && owner !== uid) return 'conflict';
  return null;
}
function writeDoc(c, path, data, merge) {
  const m = /^profiles\/([A-Za-z0-9_\-]{1,64})$/.exec(path);
  if (!m || m[1] !== c.uid) return { code: 'permission_denied', message: 'You can only change your own profile.' };
  if (data === null) {   // delete
    const old = docs.get(path); if (old && skelOwner.get(old.skel) === c.uid) skelOwner.delete(old.skel);
    docs.delete(path); saveSoon(); notifyDoc(path, old, undefined); return null;
  }
  const old = docs.get(path), next = merge ? Object.assign({}, old || {}, data) : data;
  const bad = validProfile(c.uid, next); if (bad) return { code: bad, message: bad === 'conflict' ? 'That username is taken.' : 'Invalid profile.' };
  if (old && old.skel !== next.skel && skelOwner.get(old.skel) === c.uid) skelOwner.delete(old.skel);
  skelOwner.set(next.skel, c.uid); docs.set(path, clone(next)); saveSoon(); notifyDoc(path, old, next); return null;
}

/* ---------------- rooms ---------------- */
const rooms = new Map();   // name -> Map(peerId -> {c, presence, updatedAt})
const conns = new Set(); let peerSeq = 0; const perIp = new Map();
function send(c, o) { if (c.dead) return; try { c.sock.write(frame(JSON.stringify(o))); } catch (e) { kill(c); } }
function bcastRoom(name, o, except) { const r = rooms.get(name); if (!r) return; const f = frame(JSON.stringify(o)); r.forEach((m, pid) => { if (pid !== except && !m.c.dead) { try { m.c.sock.write(f); } catch (e) { kill(m.c); } } }); }
function leaveRoom(c, name) {
  const r = rooms.get(name); if (!r || !r.has(c.peer)) return;
  r.delete(c.peer); c.rooms.delete(name); if (!r.size) rooms.delete(name); else bcastRoom(name, { t: 'pleave', room: name, peer: c.peer });
}
function kill(c) {
  if (c.dead) return; c.dead = true; conns.delete(c);
  Array.from(c.rooms).forEach(n => leaveRoom(c, n)); subs.forEach(s => { if (s.c === c) subs.delete(s); });
  if (c.ip) { const n = (perIp.get(c.ip) || 1) - 1; if (n <= 0) perIp.delete(c.ip); else perIp.set(c.ip, n); }
  try { c.sock.destroy(); } catch (e) { /* ignore */ }
}

/* ---------------- websocket framing (RFC 6455, text only) ---------------- */
function frame(str) {
  const p = Buffer.from(str), n = p.length; let h;
  if (n < 126) h = Buffer.from([0x81, n]); else if (n < 65536) { h = Buffer.alloc(4); h[0] = 0x81; h[1] = 126; h.writeUInt16BE(n, 2); } else { h = Buffer.alloc(10); h[0] = 0x81; h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([h, p]);
}
function ctl(op, payload) { const p = payload || Buffer.alloc(0); return Buffer.concat([Buffer.from([0x80 | op, p.length]), p]); }
function feed(c, chunk) {
  c.alive = true; c.buf = c.buf.length ? Buffer.concat([c.buf, chunk]) : chunk;
  for (;;) {
    const b = c.buf; if (b.length < 2) return;
    const fin = !!(b[0] & 0x80), op = b[0] & 15, masked = !!(b[1] & 0x80); let len = b[1] & 127, off = 2;
    if (!masked) return closeWith(c, 1002);
    if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; } else if (len === 127) { if (b.length < 10) return; const big = b.readBigUInt64BE(2); if (big > BigInt(MAX_MSG)) return closeWith(c, 1009); len = Number(big); off = 10; }
    if (len > MAX_MSG) return closeWith(c, 1009);
    if (b.length < off + 4 + len) return;
    const mask = b.subarray(off, off + 4), data = Buffer.from(b.subarray(off + 4, off + 4 + len));
    for (let i = 0; i < len; i++) data[i] ^= mask[i & 3];
    c.buf = b.subarray(off + 4 + len);
    if (op === 8) return closeWith(c, 1000);
    if (op === 9) { try { c.sock.write(ctl(10, data.subarray(0, 125))); } catch (e) { kill(c); } continue; }
    if (op === 10) { c.alive = true; continue; }
    if (op === 1 || op === 0) {
      c.frag = c.frag ? Buffer.concat([c.frag, data]) : data; if (c.frag.length > MAX_MSG) return closeWith(c, 1009);
      if (fin) { const s = c.frag.toString('utf8'); c.frag = null; onMessage(c, s); if (c.dead) return; }
    } else return closeWith(c, 1003);
  }
}
function closeWith(c, code) { try { const b = Buffer.alloc(2); b.writeUInt16BE(code); c.sock.write(ctl(8, b)); } catch (e) { /* ignore */ } kill(c); }

/* ---------------- protocol ---------------- */
function onMessage(c, s) {
  c.tokens = Math.min(200, c.tokens + (Date.now() - c.tl) / 1000 * 120); c.tl = Date.now();
  if (c.tokens < 1) { if (++c.drops > 400) closeWith(c, 1008); return; } c.tokens--;
  let m; try { m = JSON.parse(s); } catch (e) { return; } if (!m || typeof m !== 'object') return;
  if (m.t === 'hello') {
    if (c.uid) return; const sec = m.secret; if (typeof sec !== 'string' || sec.length < 16 || sec.length > 128) return closeWith(c, 1008);
    c.uid = crypto.createHash('sha256').update('canblixe:' + sec).digest('hex').slice(0, 20); c.peer = 'p' + (++peerSeq).toString(36) + crypto.randomBytes(3).toString('hex');
    return send(c, { t: 'welcome', uid: c.uid, peer: c.peer, v: 1 });
  }
  if (!c.uid) return;
  const rid = m.id, reply = (ok, data) => { if (rid !== undefined) send(c, ok ? { t: 'r', id: rid, ok: true, data } : { t: 'r', id: rid, ok: false, err: data }); };
  switch (m.t) {
    case 'join': {
      const name = m.room; if (typeof name !== 'string' || !ROOM_RE.test(name)) return reply(false, { code: 'invalid_argument', message: 'room' });
      if (!c.rooms.has(name) && c.rooms.size >= 4) return reply(false, { code: 'resource_exhausted', message: 'too many rooms' });
      let r = rooms.get(name); if (!r) rooms.set(name, r = new Map());
      if (!r.has(c.peer) && r.size >= 100) return reply(false, { code: 'resource_exhausted', message: 'room full' });
      let pres = {}; if (m.presence && typeof m.presence === 'object' && JSON.stringify(m.presence).length <= MAX_PRES) pres = clone(m.presence);
      const mine = { c, presence: pres, updatedAt: Date.now() }; const existed = r.has(c.peer); r.set(c.peer, mine); c.rooms.add(name);
      const roster = []; r.forEach((p, pid) => { if (pid !== c.peer) roster.push({ peer: pid, by: p.c.uid, presence: p.presence, updatedAt: p.updatedAt }); });
      send(c, { t: 'roster', room: name, peers: roster });
      if (!existed || true) bcastRoom(name, { t: 'pjoin', room: name, peer: c.peer, by: c.uid, presence: mine.presence, updatedAt: mine.updatedAt }, c.peer);
      return reply(true, null);
    }
    case 'leave': if (typeof m.room === 'string') leaveRoom(c, m.room); return reply(true, null);
    case 'pres': {
      const r = rooms.get(m.room); const mine = r && r.get(c.peer); if (!mine || !m.patch || typeof m.patch !== 'object') return;
      const next = Object.assign({}, mine.presence); Object.keys(m.patch).forEach(k => { if (m.patch[k] === null) delete next[k]; else next[k] = m.patch[k]; });
      if (JSON.stringify(next).length > MAX_PRES) return reply(false, { code: 'invalid_argument', message: 'presence too big' });
      mine.presence = next; mine.updatedAt = Date.now();
      return bcastRoom(m.room, { t: 'pres', room: m.room, peer: c.peer, by: c.uid, patch: m.patch, updatedAt: mine.updatedAt }, c.peer);
    }
    case 'ev': {
      const r = rooms.get(m.room); if (!r || !r.has(c.peer) || !TOPICS.has(m.topic)) return;
      const js = JSON.stringify(m.data === undefined ? null : m.data); if (js.length > MAX_EMIT) return;
      const sec = Math.floor(Date.now() / 1000); if (sec !== c.es) { c.es = sec; c.en = 0; } if (++c.en > 60) return;
      return bcastRoom(m.room, { t: 'ev', room: m.room, topic: m.topic, data: m.data === undefined ? null : m.data, peer: c.peer, by: c.uid }, c.peer);
    }
    case 'dget': return reply(true, docs.has(m.path) ? clone(docs.get(m.path)) : null);
    case 'dset': case 'dupd': case 'ddel': {
      const sec = Math.floor(Date.now() / 1000); if (sec !== c.ds) { c.ds = sec; c.dn = 0; } if (++c.dn > 12) return reply(false, { code: 'resource_exhausted', message: 'slow down' });
      if (typeof m.path !== 'string' || m.path.length > 128) return reply(false, { code: 'invalid_argument', message: 'path' });
      const e = writeDoc(c, m.path, m.t === 'ddel' ? null : m.data, m.t === 'dupd'); return e ? reply(false, e) : reply(true, null);
    }
    case 'dq': case 'dsub': {
      if (m.col !== 'profiles' || !Array.isArray(m.filters) || m.filters.length > 4) return reply(false, { code: 'permission_denied', message: 'collection' });
      const f = m.filters.filter(x => Array.isArray(x) && typeof x[0] === 'string' && (x[1] === '==' || x[1] === '!='));
      const out = []; docs.forEach((d, k) => { if (k.startsWith('profiles/') && matches(d, f)) out.push({ id: k.slice(9), data: d }); });
      if (m.t === 'dq') return reply(true, out);
      const sub = { c, sid: m.sid, col: 'profiles', filters: f, ids: new Set(out.map(x => x.id)) };
      if (typeof m.sid !== 'number' || Array.from(subs).filter(s => s.c === c).length >= 8) return reply(false, { code: 'resource_exhausted', message: 'subs' });
      subs.add(sub); return send(c, { t: 'dsnap', sid: m.sid, docs: out });
    }
    case 'dunsub': subs.forEach(s => { if (s.c === c && s.sid === m.sid) subs.delete(s); }); return;
    case 'dacq': {
      const p = m.path; if (typeof p !== 'string' || !/^locks\/[A-Za-z0-9_\-]{1,40}$/.test(p)) return reply(false, { code: 'permission_denied', message: 'lock path' });
      const now = Date.now(), cur = locks.get(p);
      if (cur && cur.exp > now && cur.holder !== c.uid) return reply(true, { acquired: false, expiresAt: new Date(cur.exp).toISOString() });
      const exp = now + Math.min(60000, Math.max(1000, +m.ttlMs || 30000)); locks.set(p, { holder: c.uid, exp });
      if (locks.size > 5000) locks.forEach((v, k) => { if (v.exp < now) locks.delete(k); });
      return reply(true, { acquired: true, version: 1, expiresAt: new Date(exp).toISOString(), holder: c.uid });
    }
    case 'ping': return send(c, { t: 'pong' });
  }
}

/* ---------------- http ---------------- */
const server = http.createServer((req, res) => {
  const u = new URL(req.url, 'http://x'); let p = decodeURIComponent(u.pathname);
  if (p === '/healthz') { res.writeHead(200, { 'content-type': 'application/json', 'access-control-allow-origin': '*', 'cache-control': 'no-store' }); return res.end(JSON.stringify({ ok: true, players: conns.size, rooms: rooms.size, profiles: skelOwner.size })); }
  if (p.endsWith('/')) p += 'index.html';
  const f = path.normalize(path.join(WWW, p)); if (!f.startsWith(path.normalize(WWW))) { res.writeHead(403); return res.end(); }
  fs.readFile(f, (err, buf) => {
    if (err) { res.writeHead(404, { 'content-type': 'text/plain' }); return res.end('Not found'); }
    const ext = path.extname(f).toLowerCase();
    res.writeHead(200, { 'content-type': MIME[ext] || 'application/octet-stream', 'cache-control': ext === '.html' || ext === '.js' ? 'no-cache' : 'public, max-age=86400', 'x-content-type-options': 'nosniff' }); res.end(buf);
  });
});
server.on('upgrade', (req, sock) => {
  const u = new URL(req.url, 'http://x'); const key = req.headers['sec-websocket-key'];
  if (u.pathname !== '/ws' || !key || String(req.headers.upgrade).toLowerCase() !== 'websocket' || conns.size >= MAX_CONN) { sock.end('HTTP/1.1 400 Bad Request\r\n\r\n'); return; }
  const ip = String(req.headers['x-forwarded-for'] || sock.remoteAddress || '').split(',')[0].trim();
  if ((perIp.get(ip) || 0) >= MAX_PER_IP) { sock.end('HTTP/1.1 429 Too Many Requests\r\n\r\n'); return; }
  perIp.set(ip, (perIp.get(ip) || 0) + 1);
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + crypto.createHash('sha1').update(key + GUID).digest('base64') + '\r\n\r\n');
  sock.setNoDelay(true);
  const c = { sock, ip, buf: Buffer.alloc(0), frag: null, uid: null, peer: null, rooms: new Set(), dead: false, alive: true, tokens: 200, tl: Date.now(), drops: 0, es: 0, en: 0, ds: 0, dn: 0 };
  conns.add(c);
  sock.on('data', d => { try { feed(c, d); } catch (e) { kill(c); } });
  sock.on('end', () => kill(c)); sock.on('close', () => kill(c)); sock.on('error', () => kill(c));   // http sockets are half-open: 'end' must also tear the connection down
});
setInterval(() => { conns.forEach(c => { if (!c.alive) return kill(c); c.alive = false; try { c.sock.write(ctl(9)); } catch (e) { kill(c); } }); }, 25000).unref();
if (require.main === module) server.listen(PORT, () => console.log('Canblixe server on :' + PORT + ' (data ' + DATA_DIR + ', www ' + WWW + ')'));
module.exports = server;
