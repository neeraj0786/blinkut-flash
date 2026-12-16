// Public gateway: JWT auth, per-user rate limits, a waiting room for flash products, backpressure,
// correlation ids, and the ops endpoints (RED metrics, AI ops copilot, dashboard, docs).
process.env.SERVICE = 'gateway';
const crypto = require('node:crypto');
const path = require('node:path');
const fs = require('node:fs');
const jwt = require('jsonwebtoken');
const { z } = require('zod');
const { open } = require('../lib/db');
const { serve, call, HttpError } = require('../lib/http');
const { redis } = require('../lib/redis');
const ops = require('./ops');
const log = require('../lib/log');
const U = { inv: process.env.INVENTORY_URL || 'http://localhost:4101', cat: process.env.CATALOG_URL || 'http://localhost:4102', chk: process.env.CHECKOUT_URL || 'http://localhost:4103' };
const JWT = process.env.JWT_SECRET;
const db = open('gateway', 'CREATE TABLE IF NOT EXISTS users (id TEXT PRIMARY KEY, email TEXT UNIQUE, role TEXT, created_at INTEGER);');
const RATE = Number(process.env.RATE_PER_SEC || 10);
const BURST = Number(process.env.RATE_BURST || 20);
const ROOM = Number(process.env.WAITING_ROOM_SLOTS || 200);
const user = (headers, role) => {
  const m = (headers.authorization || '').match(/^Bearer (.+)$/);
  let p = null; try { p = m && jwt.verify(m[1], JWT); } catch {}
  if (!p) throw new HttpError(401, 'UNAUTHENTICATED', 'Send Authorization: Bearer <token>');
  if (role && p.role !== role) throw new HttpError(403, 'FORBIDDEN', `Needs role ${role}`);
  return p;
};
// Token bucket per user in Redis (atomic Lua).
const LUA = `local t=redis.call('HMGET',KEYS[1],'tok','ts') local now=tonumber(ARGV[1]) local rate=tonumber(ARGV[2]) local burst=tonumber(ARGV[3])
local tok=tonumber(t[1]) or burst local ts=tonumber(t[2]) or now tok=math.min(burst,tok+(now-ts)*rate/1000)
if tok<1 then redis.call('HMSET',KEYS[1],'tok',tok,'ts',now) redis.call('PEXPIRE',KEYS[1],60000) return 0 end
redis.call('HMSET',KEYS[1],'tok',tok-1,'ts',now) redis.call('PEXPIRE',KEYS[1],60000) return 1`;
const limit = async (uid) => { if (!(await redis.eval(LUA, 1, `rl:${uid}`, Date.now(), RATE, BURST))) throw new HttpError(429, 'RATE_LIMITED', 'Too many requests', { retry_after: 1 }); };
// Waiting room: at most ROOM requests in flight per flash product; others get 429 with a queue position hint.
const enterRoom = async (product) => {
  const k = `room:${product}`;
  const n = await redis.incr(k); await redis.pexpire(k, 10000);
  if (n > ROOM) { await redis.decr(k); throw new HttpError(429, 'WAITING_ROOM', 'High demand: you are in the waiting room, retry shortly', { retry_after: 2, position: n - ROOM }); }
  return () => redis.decr(k).catch(() => null);
};
const pass = (r) => { if (r.status >= 400) throw new HttpError(r.status, r.body?.error?.code || 'UPSTREAM', r.body?.error?.message || 'Upstream error', r.body?.error); return { __status: r.status, __body: r.body }; };
const file = (f, type) => ({ __raw: fs.readFileSync(path.join(__dirname, '..', 'public', f)), type });
serve(Number(process.env.PORT || 8080), {
  'GET /api/health': () => ({ status: 'ok' }),
  'POST /api/eval/setup': async ({ body, cid }) => {
    if (process.env.EVAL_MODE !== 'true') throw new HttpError(404, 'NOT_FOUND', 'No such route');
    const b = z.object({ store_id: z.string().default('S001'), product_id: z.string().default('P-FLASH'), stock: z.number().int().min(0).max(100000).default(50), users: z.number().int().min(1).max(500).default(10) }).parse(body || {});
    await call(U.inv, 'POST', '/internal/seed', { store_id: b.store_id, product_id: b.product_id, stock: b.stock }, cid);
    const run = crypto.randomBytes(3).toString('hex');
    const users = Array.from({ length: b.users }, (_, i) => {
      const id = `u_${run}_${i}`; db.prepare('INSERT INTO users VALUES (?,?,?,?)').run(id, `${id}@blinkut.test`, 'customer', Date.now());
      return { id, token: jwt.sign({ sub: id, role: 'customer' }, JWT, { expiresIn: '6h' }) };
    });
    return { __status: 201, __body: { store_id: b.store_id, product_id: b.product_id, stock: b.stock, users } };
  },
  'GET /api/stores/:storeId/products': async ({ params, cid }) => {
    const r = await call(U.cat, 'GET', `/internal/stores/${encodeURIComponent(params.storeId)}/products`, null, cid, 1500)
      .catch(async () => ({ status: 200, body: { store_id: params.storeId, degraded: true, products: JSON.parse((await redis.get(`catalog:last:${params.storeId}`)) || '[]') } }));
    if (r.status === 200 && !r.body.degraded) redis.set(`catalog:last:${params.storeId}`, JSON.stringify(r.body.products), 'EX', 3600).catch(() => null);
    return pass(r);
  },
  'POST /api/cart/reserve': async ({ headers, body, cid }) => {
    const u = user(headers); await limit(u.sub);
    const b = z.object({ store_id: z.string(), product_id: z.string(), qty: z.number().int().min(1).max(5).default(1) }).parse(body);
    const leave = await enterRoom(b.product_id);
    try { return pass(await call(U.inv, 'POST', '/internal/reserve', { ...b, user_id: u.sub }, cid, 2500)); }
    catch (e) { if (e.name === 'TimeoutError') throw new HttpError(503, 'BUSY', 'Inventory is busy, retry', { retry_after: 1 }); throw e; }
    finally { leave(); }
  },
  'POST /api/checkout': async ({ headers, body, cid }) => {
    const u = user(headers); await limit(u.sub);
    const key = headers['idempotency-key'];
    if (!key) throw new HttpError(400, 'IDEMPOTENCY_KEY_REQUIRED', 'Send an Idempotency-Key header');
    const b = z.object({ reservation_id: z.string() }).parse(body);
    return pass(await call(U.chk, 'POST', '/internal/checkout', { user_id: u.sub, reservation_id: b.reservation_id, idem_key: key }, cid, 8000));
  },
  'POST /api/payments/webhook': async ({ raw, headers, cid }) => {
    const r = await fetch(`${U.chk}/internal/payments/webhook`, { method: 'POST', headers: { 'content-type': 'application/json', 'x-signature': headers['x-signature'] || '', 'x-internal-token': process.env.INTERNAL_TOKEN, 'x-correlation-id': cid }, body: raw });
    return pass({ status: r.status, body: await r.json().catch(() => ({})) });
  },
  'GET /api/orders/:id': async ({ headers, params, cid }) => {
    const u = user(headers);
    const r = await call(U.chk, 'GET', `/internal/orders/${encodeURIComponent(params.id)}`, null, cid);
    if (r.status === 200 && r.body.user_id !== u.sub && u.role !== 'admin') throw new HttpError(404, 'ORDER_NOT_FOUND', 'No such order');
    if (r.body) delete r.body.user_id;
    return pass(r);
  },
  'GET /api/ops/metrics': ({ query }) => ops.metrics(Number(query.minutes || 30)),
  'POST /api/ops/ask': async ({ headers, body }) => { const u = user(headers); if (u.role !== 'admin') throw new HttpError(403, 'FORBIDDEN', 'Admins only'); return ops.ask(String(body.question || '')); },
  'POST /api/admin/token': ({ body }) => { if (!process.env.ADMIN_KEY || body.key !== process.env.ADMIN_KEY) throw new HttpError(401, 'BAD_KEY', 'Wrong admin key'); return { token: jwt.sign({ sub: 'admin', role: 'admin' }, JWT, { expiresIn: '12h' }) }; },
  'GET /dashboard': () => file('dashboard.html', 'text/html'),
  'GET /docs': () => file('docs.html', 'text/html'),
  'GET /openapi.json': () => file('openapi.json', 'application/json'),
  'GET /events': () => file('events.md', 'text/markdown'),
});
log.info('gateway up');
