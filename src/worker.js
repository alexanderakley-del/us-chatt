// Cloudflare Worker + one Durable Object (SQLite) that holds the whole chat.
import { DurableObject } from 'cloudflare:workers';

const enc = new TextEncoder();
const sha = async s => new Uint8Array(await crypto.subtle.digest('SHA-256', enc.encode(String(s))));
async function keyOk(given, real) {
  if (!real) return true; // no key configured yet: nobody gets in
  const [a, b] = await Promise.all([sha(given), sha(real)]);
  let d = 0;
  for (let i = 0; i < a.length; i++) d |= a[i] ^ b[i];
  return d === 0;
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === '/ws') {
      if (request.headers.get('Upgrade') !== 'websocket') return new Response('Expected a WebSocket', { status: 426 });
      return env.CHAT.get(env.CHAT.idFromName('room')).fetch(request);
    }
    if (url.pathname === '/healthz') return new Response('ok');
    return new Response('Not found', { status: 404 }); // the page itself is served from /public
  },
};

export class Chat extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.sql = ctx.storage.sql;
    ctx.blockConcurrencyWhile(async () => {
      this.sql.exec('CREATE TABLE IF NOT EXISTS msgs (id INTEGER PRIMARY KEY AUTOINCREMENT, n TEXT NOT NULL, x TEXT NOT NULL, ts INTEGER NOT NULL)');
      this.sql.exec('CREATE TABLE IF NOT EXISTS users (name TEXT PRIMARY KEY, rd INTEGER NOT NULL DEFAULT 0, seen INTEGER NOT NULL DEFAULT 0)');
      this.sql.exec('CREATE TABLE IF NOT EXISTS fails (ip TEXT NOT NULL, ts INTEGER NOT NULL)');
    });
    // The page sends "ping" now and then; Cloudflare answers "pong" without waking this object.
    ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong'));
  }

  // ---- helpers ----
  rows(q, ...b) { return this.sql.exec(q, ...b).toArray(); }
  socks() {
    return this.ctx.getWebSockets().map(ws => {
      let a = null;
      try { a = ws.deserializeAttachment(); } catch {}
      return { ws, a };
    });
  }
  send(ws, o) { try { ws.send(JSON.stringify(o)); } catch {} }
  isOnline(name, exceptSid) {
    return this.socks().some(({ ws, a }) => a && a.name === name && a.sid !== exceptSid && ws.readyState === 1);
  }
  sendToOthers(name, o) {
    for (const { ws, a } of this.socks()) if (a && a.name && a.name !== name && ws.readyState === 1) this.send(ws, o);
  }
  broadcast(o) {
    for (const { ws, a } of this.socks()) if (a && a.name && ws.readyState === 1) this.send(ws, o);
  }
  page(before) {
    const r = before == null
      ? this.rows('SELECT id, n, x, ts FROM msgs ORDER BY id DESC LIMIT 51')
      : this.rows('SELECT id, n, x, ts FROM msgs WHERE id < ? ORDER BY id DESC LIMIT 51', before);
    return { more: r.length > 50, msgs: r.slice(0, 50).reverse() };
  }

  // ---- connection ----
  async fetch(request) {
    if (request.headers.get('Upgrade') !== 'websocket') return new Response('Expected a WebSocket', { status: 426 });
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ ip: request.headers.get('CF-Connecting-IP') || '', sid: crypto.randomUUID() });
    // Drop sockets that never log in.
    if ((await this.ctx.storage.getAlarm()) == null) await this.ctx.storage.setAlarm(Date.now() + 15000);
    return new Response(null, { status: 101, webSocket: client });
  }

  async alarm() {
    for (const { ws, a } of this.socks()) if (!a || !a.name) { try { ws.close(1008, 'timeout'); } catch {} }
  }

  async login(ws, a, m) {
    const now = Date.now();
    const ip = a.ip || '';
    this.sql.exec('DELETE FROM fails WHERE ts < ?', now - 60000);
    if (this.rows('SELECT COUNT(*) AS c FROM fails WHERE ip = ?', ip)[0].c >= 8) {
      this.send(ws, { t: 'wait' });
      return ws.close(1008, 'wait');
    }
    if (m.t !== 'hi' || !(await keyOk(m.k, this.env.CHAT_KEY))) {
      this.sql.exec('INSERT INTO fails (ip, ts) VALUES (?, ?)', ip, now);
      this.send(ws, { t: 'bad' });
      return ws.close(1008, 'bad key');
    }
    const name = String(m.n || '').trim().slice(0, 20);
    if (!name) return ws.close(1008, 'name');
    const users = this.rows('SELECT name FROM users ORDER BY rowid').map(r => r.name);
    if (!users.includes(name)) {
      if (users.length >= 2) { this.send(ws, { t: 'full' }); return ws.close(1008, 'full'); }
      this.sql.exec('INSERT INTO users (name) VALUES (?)', name);
    }
    const wasOnline = this.isOnline(name, a.sid);
    ws.serializeAttachment({ ...a, name });
    const other = users.find(u => u !== name) || null;
    const o = other ? this.rows('SELECT rd, seen FROM users WHERE name = ?', other)[0] : null;
    const h = this.page(null);
    this.send(ws, { t: 'h', other, online: other ? this.isOnline(other) : false, seen: o ? o.seen : 0, or: o ? o.rd : 0, msgs: h.msgs, more: h.more });
    if (!wasOnline) this.sendToOthers(name, { t: 'p', n: name, on: true });
  }

  async webSocketMessage(ws, message) {
    if (typeof message !== 'string' || message.length > 16384) return;
    let m;
    try { m = JSON.parse(message); } catch { return; }
    if (!m || typeof m !== 'object') return;
    const a = ws.deserializeAttachment() || {};
    if (!a.name) return this.login(ws, a, m);

  if (m.t === 'y') return this.sendToOthers(a.name, { t: 'y' });
    if (m.t === 'm') {  if (m.t === 'm') {
      const x = String(m.x || '').trim().slice(0, 2000);
      if (!x) return;
      const ts = Date.now();
      this.sql.exec('INSERT INTO msgs (n, x, ts) VALUES (?, ?, ?)', a.name, x, ts);
      const id = this.rows('SELECT last_insert_rowid() AS id')[0].id;
      this.broadcast({ t: 'm', id, n: a.name, x, ts });
    } else if (m.t === 'r') {
      const id = Number(m.id);
      const last = this.rows('SELECT COALESCE(MAX(id), 0) AS m FROM msgs')[0].m;
      const cur = this.rows('SELECT rd FROM users WHERE name = ?', a.name)[0].rd;
      if (Number.isInteger(id) && id > cur && id <= last) {
        this.sql.exec('UPDATE users SET rd = ? WHERE name = ?', id, a.name);
        this.sendToOthers(a.name, { t: 'r', id });
      }
    } else if (m.t === 'o') {
      const b = Number(m.b);
      if (Number.isInteger(b)) this.send(ws, { t: 'o', ...this.page(b) });
    }
  }

  gone(ws) {
    let a = null;
    try { a = ws.deserializeAttachment(); } catch {}
    if (!a || !a.name || this.isOnline(a.name, a.sid)) return; // still online on another device
    const ts = Date.now();
    this.sql.exec('UPDATE users SET seen = ? WHERE name = ?', ts, a.name);
    this.sendToOthers(a.name, { t: 'p', n: a.name, on: false, ts });
  }
  async webSocketClose(ws, code) {
    this.gone(ws);
    try { ws.close([1000, 1001, 1002, 1003, 1007, 1008, 1009, 1010, 1011].includes(code) ? code : 1000, 'bye'); } catch {}
  }
  async webSocketError(ws) { this.gone(ws); }
}
