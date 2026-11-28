'use strict';
/* Canblixe relay server. No dependencies: Node 18+ only.
   - serves the game (../www) over HTTP
   - /ws : WebSocket for rooms (multiplayer) and the small profile database (accounts, unique usernames)
   - accounts: unique usernames, passwords (scrypt-hashed, never sent anywhere), log in from any device
   Env: PORT (8080), DATA_DIR (./data), WWW_DIR (../www), MAX_CONN (800), MAX_PER_IP (24),
        PERSIST_URL + PERSIST_TOKEN (optional: an Upstash / Vercel KV style Redis REST database that keeps accounts when the host erases its disk) */
const http = require('http'), crypto = require('crypto'), fs = require('fs'), path = require('path');
const PORT = +process.env.PORT || 8080;
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const WWW = process.env.WWW_DIR || path.join(__dirname, '..', 'www');
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const MAX_MSG = 16 * 1024, MAX_PRES = 4096, MAX_EMIT = 4096, MAX_ROOM = 64, MAX_CONN = +process.env.MAX_CONN || 800, MAX_PER_IP = +process.env.MAX_PER_IP || 24;   // per-IP cap: raise it if many players share one network
const TOPICS = new Set(['chat', 'mm', 'fx']);
const ROOM_RE = /^[A-Za-z0-9_.:\-]{0,64}$/;
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8', '.json': 'application/json', '.webmanifest': 'application/manifest+json', '.png': 'image/png', '.jpg': 'image/jpeg', '.svg': 'image/svg+xml', '.ico': 'image/x-icon', '.ttf': 'font/ttf' };

/* ---------------- database: profiles (public), passwords + device links (private), kept in memory and persisted ----------------
   Persistence, either or both:
   1. PERSIST_URL + PERSIST_TOKEN (or Upstash's own UPSTASH_REDIS_REST_URL + UPSTASH_REDIS_REST_TOKEN): a Redis REST database (Upstash has a free plan). Accounts survive restarts and redeploys even on hosts that erase their disk.
   2. DATA_DIR (default ./data): one JSON file. Survives restarts only when DATA_DIR sits on a persistent disk / volume. */
fs.mkdirSync(DATA_DIR, { recursive: true });
const DB_FILE = path.join(DATA_DIR, 'db.json');
const envOf = (...ks) => { for (const k of ks) { const v = String(process.env[k] || '').trim().replace(/^["']|["']$/g, ''); if (v) return v; } return ''; };
const REMOTE = envOf('PERSIST_URL', 'UPSTASH_REDIS_REST_URL', 'KV_REST_API_URL').replace(/\/+$/, ''), RTOK = envOf('PERSIST_TOKEN', 'UPSTASH_REDIS_REST_TOKEN', 'KV_REST_API_TOKEN'), RKEY = process.env.PERSIST_KEY || 'canblixe:v1';
const docs = new Map();            // 'profiles/<uid>' -> profile (anyone may read profiles)
const priv = new Map();            // 'auth/<skel>' -> {uid,s,h,t} password record;  'link/<sha256>' -> {uid,t} a device key signed in to an account. Never sent to clients.
const skelOwner = new Map();       // username skeleton -> uid
const linksByUid = new Map();      // uid -> ['link/..', ...] oldest first
const locks = new Map();           // 'locks/<skel>' -> {holder, exp}
const sleep = ms => new Promise(r => setTimeout(r, ms));
const valOf = k => (k.startsWith('profiles/') ? docs.get(k) : priv.get(k));
function putVal(k, v) { if (k.startsWith('profiles/')) docs.set(k, v); else if (k.startsWith('auth/') || k.startsWith('link/')) priv.set(k, v); }
function loadObject(j) { Object.keys(j).forEach(k => { let v = j[k]; if (typeof v === 'string') { try { v = JSON.parse(v); } catch (e) { return; } } if (v && typeof v === 'object') putVal(k, v); }); }
function rebuildIndex() {
  skelOwner.clear(); linksByUid.clear();
  docs.forEach((d, k) => { if (d && typeof d.skel === 'string' && !skelOwner.has(d.skel)) skelOwner.set(d.skel, k.slice(9)); });
  const ls = []; priv.forEach((v, k) => { if (k.startsWith('link/') && v && v.uid) ls.push([k, v]); });
  ls.sort((x, y) => (x[1].t || 0) - (y[1].t || 0)).forEach(([k, v]) => { const a = linksByUid.get(v.uid) || []; a.push(k); linksByUid.set(v.uid, a); });
}
let ready = false, storeInfo = REMOTE ? 'remote' : 'disk';

/* disk: one JSON file, rewritten a moment after any change */
let saveT = null;
function snapshot() { const o = {}; docs.forEach((v, k) => { o[k] = v; }); priv.forEach((v, k) => { o[k] = v; }); return o; }
function writeDisk() { const tmp = DB_FILE + '.tmp'; try { fs.writeFileSync(tmp, JSON.stringify(snapshot())); fs.renameSync(tmp, DB_FILE); } catch (e) { console.error('db save failed', e.message); } }
function saveSoon() { if (saveT) return; saveT = setTimeout(() => { saveT = null; writeDisk(); }, 400); }

/* remote: a Redis hash (one field per record) over the Upstash-style REST API; changes are batched and retried until they stick */
async function rcmd(cmds) {
  const r = await fetch(REMOTE + '/pipeline', { method: 'POST', headers: { authorization: 'Bearer ' + RTOK, 'content-type': 'application/json' }, body: JSON.stringify(cmds), signal: AbortSignal.timeout(20000) });
  if (!r.ok) throw new Error('persist server answered ' + r.status);
  const j = await r.json(); if (!Array.isArray(j)) throw new Error('unexpected persist answer');
  return j.map(x => { if (x && x.error) throw new Error(String(x.error).slice(0, 120)); return x ? x.result : null; });
}
const dirty = new Set(); let flushing = false, flushT = null, flushFails = 0;
function markDirty(k) { if (!REMOTE) return; dirty.add(k); if (!flushT && !flushing && ready) flushT = setTimeout(flush, 500); }
async function flush() {
  flushT = null; if (flushing || !dirty.size || !REMOTE) return; flushing = true;
  const keys = Array.from(dirty).slice(0, 200); keys.forEach(k => dirty.delete(k));
  try { await rcmd(keys.map(k => { const v = valOf(k); return v === undefined ? ['HDEL', RKEY, k] : ['HSET', RKEY, k, JSON.stringify(v)]; })); flushFails = 0; }
  catch (e) { keys.forEach(k => dirty.add(k)); flushFails++; console.error('persist write failed (will retry):', e.message); }
  flushing = false; if (dirty.size && !flushT) flushT = setTimeout(flush, flushFails ? Math.min(30000, 1000 * Math.pow(2, flushFails)) : 200);
}
const touch = k => { saveSoon(); markDirty(k); };

async function boot() {
  try { loadObject(JSON.parse(fs.readFileSync(DB_FILE, 'utf8'))); } catch (e) { /* first run */ }
  if (REMOTE) {
    for (let n = 0; ; n++) {
      try {
        const res = (await rcmd([['HGETALL', RKEY]]))[0], remote = {};
        if (Array.isArray(res)) { for (let i = 0; i + 1 < res.length; i += 2) remote[res[i]] = res[i + 1]; } else if (res && typeof res === 'object') Object.assign(remote, res);
        if (Object.keys(remote).length) { docs.clear(); priv.clear(); loadObject(remote); }                       // the remote database is the truth
        else { docs.forEach((v, k) => markDirty(k)); priv.forEach((v, k) => markDirty(k)); }                      // brand new remote: start it from whatever the disk had
        break;
      } catch (e) { console.error('persist load failed, retrying:', e.message); await sleep(Math.min(15000, 1500 * (n + 1))); }
    }
  }
  rebuildIndex(); ready = true;
  console.log('database ready: ' + skelOwner.size + ' accounts, storage ' + storeInfo + (REMOTE ? ' (' + REMOTE.replace(/^https?:\/\//, '').slice(0, 40) + ')' : ', ' + DATA_DIR));
  if (dirty.size) flush();
}
async function shutdown() {
  try {
    if (saveT) { clearTimeout(saveT); saveT = null; writeDisk(); }
    if (REMOTE) { clearTimeout(flushT); const t0 = Date.now(); while ((dirty.size || flushing) && Date.now() - t0 < 9000) { if (!flushing) await flush(); else await sleep(50); } }
  } catch (e) { /* ignore */ }
  process.exit(0);
}
process.on('SIGTERM', shutdown); process.on('SIGINT', shutdown);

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
    const old = docs.get(path); if (old && skelOwner.get(old.skel) === c.uid) { skelOwner.delete(old.skel); dropAuth(old.skel, c.uid); }
    docs.delete(path); touch(path); notifyDoc(path, old, undefined); return null;
  }
  const old = docs.get(path), next = merge ? Object.assign({}, old || {}, data) : data;
  const bad = validProfile(c.uid, next); if (bad) return { code: bad, message: bad === 'conflict' ? 'That username is taken.' : 'Invalid profile.' };
  if (old && old.skel !== next.skel && skelOwner.get(old.skel) === c.uid) { skelOwner.delete(old.skel); moveAuth(old.skel, next.skel, c.uid); }
  skelOwner.set(next.skel, c.uid); docs.set(path, clone(next)); touch(path); notifyDoc(path, old, next); return null;
}

/* ---------------- passwords + signing in on other devices ---------------- */
const PW_MIN = 6, PW_MAX = 72, MAX_LINKS = 12;
const scryptP = (pw, salt) => new Promise((res, rej) => crypto.scrypt(pw, salt, 32, { N: 16384, r: 8, p: 1, maxmem: 64 * 1024 * 1024 }, (e, k) => (e ? rej(e) : res(k))));
const normPw = p => String(p).normalize('NFKC');
async function hashPw(pw) { const salt = crypto.randomBytes(16); return { s: salt.toString('hex'), h: (await scryptP(normPw(pw), salt)).toString('hex') }; }
async function checkPw(rec, pw) { const h = await scryptP(normPw(pw), Buffer.from(rec.s, 'hex')), b = Buffer.from(rec.h, 'hex'); return b.length === h.length && crypto.timingSafeEqual(b, h); }
const okPw = p => typeof p === 'string' && p.length >= PW_MIN && p.length <= PW_MAX;
const okSecret = x => typeof x === 'string' && x.length >= 16 && x.length <= 128 && !/[^A-Za-z0-9_\-]/.test(x);
const secretHash = sec => crypto.createHash('sha256').update('canblixe:' + sec).digest('hex');
const authOf = (skel, uid) => { const a = priv.get('auth/' + skel); return a && a.uid === uid ? a : null; };
function setAuth(skel, uid, rec) { const k = 'auth/' + skel; priv.set(k, { uid, s: rec.s, h: rec.h, t: Date.now() }); touch(k); }
function dropAuth(skel, uid) { const k = 'auth/' + skel; if (authOf(skel, uid)) { priv.delete(k); touch(k); } }
function moveAuth(from, to, uid) { const a = authOf(from, uid); if (a) { priv.delete('auth/' + from); touch('auth/' + from); setAuth(to, uid, a); } }
function linkSecret(sec, uid) {       // this device key now opens that account
  const k = 'link/' + secretHash(sec), old = priv.get(k);
  if (old && old.uid !== uid) { const l = linksByUid.get(old.uid); if (l) linksByUid.set(old.uid, l.filter(x => x !== k)); }
  priv.set(k, { uid, t: Date.now() }); touch(k);
  const l = (linksByUid.get(uid) || []).filter(x => x !== k); l.push(k);
  while (l.length > MAX_LINKS) { const gone = l.shift(); priv.delete(gone); touch(gone); }
  linksByUid.set(uid, l);
}
const fails = new Map(); let pwBusy = 0;
function blocked(key, limit, windowMs) { const now = Date.now(); let f = fails.get(key); if (!f || now - f.t > windowMs) { f = { n: 0, t: now }; fails.set(key, f); if (fails.size > 20000) fails.forEach((v, k) => { if (now - v.t > windowMs) fails.delete(k); }); } return f.n >= limit; }
const addFail = key => { const f = fails.get(key); if (f) f.n++; };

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
    { const h = secretHash(sec), lk = priv.get('link/' + h); c.uid = lk && lk.uid ? lk.uid : h.slice(0, 20); } c.peer = 'p' + (++peerSeq).toString(36) + crypto.randomBytes(3).toString('hex');
    return send(c, { t: 'welcome', uid: c.uid, peer: c.peer, v: 2, pw: true });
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
    case 'authinfo': { const p = docs.get('profiles/' + c.uid); return reply(true, { profile: !!p, has: !!(p && authOf(p.skel, c.uid)) }); }
    case 'setpw': {
      const p = docs.get('profiles/' + c.uid); if (!p) return reply(false, { code: 'no_profile', message: 'Make your account first.' });
      if (!okPw(m.pass)) return reply(false, { code: 'weak_password', message: 'Use ' + PW_MIN + ' to ' + PW_MAX + ' characters.' });
      const cur = authOf(p.skel, c.uid), key = 'o:' + c.uid;
      if (cur && blocked(key, 6, 300000)) return reply(false, { code: 'rate', message: 'Too many tries. Wait a few minutes.' });
      if (cur && (typeof m.old !== 'string' || m.old.length > PW_MAX)) return reply(false, { code: 'bad_password', message: 'Type your current password first.' });
      if (pwBusy >= 4) return reply(false, { code: 'busy', message: 'Busy. Try again in a moment.' });
      pwBusy++;
      (async () => {
        if (cur && !(await checkPw(cur, m.old))) { addFail(key); return reply(false, { code: 'bad_password', message: 'Your current password is not right.' }); }
        const rec = await hashPw(m.pass); setAuth(p.skel, c.uid, rec); return reply(true, { has: true });
      })().catch(() => reply(false, { code: 'internal', message: 'Could not save the password.' })).finally(() => { pwBusy--; });
      return;
    }
    case 'login': {
      const skel = m.skel; if (typeof skel !== 'string' || !/^[a-z0-9]{1,40}$/.test(skel) || typeof m.pass !== 'string' || m.pass.length > PW_MAX || !okSecret(m.secret)) return reply(false, { code: 'invalid_argument', message: 'Type your username and password.' });
      const k1 = 's:' + skel + '|' + c.ip, k2 = 'i:' + c.ip;
      if (blocked(k1, 6, 300000) || blocked(k2, 25, 600000)) return reply(false, { code: 'rate', message: 'Too many tries. Wait a few minutes and try again.' });
      const rec = priv.get('auth/' + skel), owner = skelOwner.get(skel);
      if (!rec || !owner || rec.uid !== owner) { addFail(k2); return reply(false, { code: owner ? 'no_password' : 'no_account', message: owner ? 'That account has no password yet. Open Canblixe on the phone you made it on and add one (More, Server and account key).' : 'No account has that username.' }); }
      if (pwBusy >= 4) return reply(false, { code: 'busy', message: 'Busy. Try again in a moment.' });
      pwBusy++;
      (async () => {
        if (!(await checkPw(rec, m.pass))) { addFail(k1); addFail(k2); return reply(false, { code: 'bad_password', message: 'Wrong password.' }); }
        linkSecret(m.secret, rec.uid); const p = docs.get('profiles/' + rec.uid); return reply(true, { uid: rec.uid, name: p ? p.name : '' });
      })().catch(() => reply(false, { code: 'internal', message: 'Could not log in.' })).finally(() => { pwBusy--; });
      return;
    }
    case 'dget': if (typeof m.path !== 'string' || !m.path.startsWith('profiles/')) return reply(false, { code: 'permission_denied', message: 'path' }); return reply(true, docs.has(m.path) ? clone(docs.get(m.path)) : null);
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


function setupPage(host) {
  const skel = n => String(n).toLowerCase().replace(/rn/g, 'm').replace(/vv/g, 'w').replace(/[il1!|]/g, 'l').replace(/[o0]/g, 'o').replace(/[s5$]/g, 's').replace(/[^a-z0-9]/g, '');
  const taken = skelOwner.has(skel('canblixe')), perm = !!REMOTE && ready && flushFails === 0, pending = dirty.size;
  const box = (cls, t, d) => '<div class="b ' + cls + '"><b>' + t + '</b><br>' + d + '</div>';
  const store = !ready ? box('w', 'Starting up...', 'Waiting for the database. This page refreshes by itself.')
    : REMOTE ? (perm ? box('g', 'Accounts are saved permanently', 'Usernames and passwords survive restarts, sleeping and redeploys.' + (pending ? ' (' + pending + ' change(s) being saved)' : '')) : box('r', 'The database is not answering', 'Check the two values you pasted in Render. The server keeps retrying and keeps your changes until it works.'))
    : box('w', 'Accounts are NOT permanent yet', 'They are saved on this server\'s disk only. On Render\'s free plan that disk is erased whenever the server sleeps or restarts, so names and passwords would be lost.');
  const steps = REMOTE ? '' : `<h2>Fix it in 3 minutes (free)</h2><ol>
<li>Go to <b>upstash.com</b>, sign up (free), click <b>Create Database</b> (Redis, any region, Free plan).</li>
<li>On the database page, open the <b>REST API</b> section and the <b>.env</b> tab, then press copy.</li>
<li>In <b>Render</b>: your service, <b>Environment</b>, <b>Add from .env</b>, paste, <b>Save</b>. Render restarts the server.</li>
<li>Come back to this page. It turns green.</li></ol><p class="s">Prefer paying instead? On Render choose the Starter plan and add a <b>Disk</b> with mount path <b>/data</b>. No other account needed.</p>`;
  return '<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Canblixe server</title>' + (ready ? '' : '<meta http-equiv="refresh" content="4">') +
    '<style>body{margin:0;background:#0d1b2c;color:#e9eef5;font:16px/1.5 system-ui,sans-serif}main{max-width:560px;margin:0 auto;padding:24px 18px}h1{font-size:26px;margin:0 0 4px}h2{font-size:18px;margin:26px 0 6px}.b{border-radius:12px;padding:14px 16px;margin:14px 0}.g{background:#12351f;border:1px solid #2ea85a}.r{background:#3a1717;border:1px solid #d9534f}.w{background:#3a2e10;border:1px solid #e0a82e}.s{color:#9fb3c8;font-size:14px}a{color:#6cc4ff}li{margin:6px 0}</style></head><body><main>' +
    '<h1>Canblixe server</h1><div class="s">' + skelOwner.size + ' account' + (skelOwner.size === 1 ? '' : 's') + ' · ' + conns.size + ' online now</div>' + store +
    box(taken ? 'g' : 'w', taken ? 'The name Canblixe is taken' : 'The name Canblixe is still free', taken ? 'Whoever claimed it first has the blue verified check.' : 'Sign up as <b>Canblixe</b> now: the first person to claim it gets the verified check.') +
    steps + '<p class="s" style="margin-top:28px"><a href="/">Open the game</a></p></main></body></html>';
}

/* ---------------- http ---------------- */
const server = http.createServer((req, res) => {
  const u = new URL(req.url, 'http://x'); let p = decodeURIComponent(u.pathname);
  if (p === '/healthz') { res.writeHead(200, { 'content-type': 'application/json', 'access-control-allow-origin': '*', 'cache-control': 'no-store' }); return res.end(JSON.stringify({ ok: true, ready, store: storeInfo, players: conns.size, rooms: rooms.size, profiles: skelOwner.size })); }
  if (p === '/setup') { res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store' }); return res.end(setupPage()); }
  if (/^\/(server\.js|package\.json|dockerfile|readme\.md)$/i.test(p)) { res.writeHead(404, { 'content-type': 'text/plain' }); return res.end('Not found'); }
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
  if (!ready) { sock.end('HTTP/1.1 503 Service Unavailable\r\nRetry-After: 3\r\n\r\n'); return; }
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
if (require.main === module) { server.listen(PORT, () => console.log('Canblixe server on :' + PORT + ' (www ' + WWW + ')')); boot(); } else boot();
module.exports = server;
