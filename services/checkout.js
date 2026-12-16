// Checkout saga: reserve (done by the client) -> hold -> payment (async, signed webhook) -> confirm,
// with compensation: payment failed or timed out -> release stock; reservation lost after payment -> refund.
// Idempotent everywhere: checkout by Idempotency-Key, webhooks by event id, inventory calls by reservation id.
process.env.SERVICE = 'checkout';
const crypto = require('node:crypto');
const { z } = require('zod');
const { open } = require('../lib/db');
const { serve, call, HttpError, internalOnly } = require('../lib/http');
const bus = require('../lib/bus');
const log = require('../lib/log');
const INV = process.env.INVENTORY_URL || 'http://localhost:4101';
const PAY = process.env.PAYMENTS_URL || 'http://localhost:4104';
const SECRET = process.env.PAYMENT_WEBHOOK_SECRET;
const PAYMENT_TIMEOUT_MS = Number(process.env.PAYMENT_TIMEOUT_MS || 45000);
const db = open('checkout', `CREATE TABLE IF NOT EXISTS orders (id TEXT PRIMARY KEY, user_id TEXT, reservation_id TEXT UNIQUE, store_id TEXT, product_id TEXT, qty INTEGER,
  amount INTEGER, status TEXT, idem_key TEXT, request_hash TEXT, payment_id TEXT, failure TEXT, correlation_id TEXT, created_at INTEGER, updated_at INTEGER, UNIQUE (user_id, idem_key));`);
const view = (o) => o && { id: o.id, status: o.status, store_id: o.store_id, product_id: o.product_id, qty: o.qty, amount: o.amount, reservation_id: o.reservation_id, failure: o.failure, created_at: new Date(o.created_at).toISOString(), updated_at: new Date(o.updated_at).toISOString() };
const setStatus = (id, from, to, failure, cid) => db.tx(() => {
  const r = db.prepare('UPDATE orders SET status = ?, failure = ?, updated_at = ? WHERE id = ? AND status = ?').run(to, failure ?? null, Date.now(), id, from);
  if (r.changes) { const o = db.prepare('SELECT * FROM orders WHERE id = ?').get(id); bus.enqueue(db, 'orders', o.product_id, `order.${to.toLowerCase()}`, { order_id: id, user_id: o.user_id, status: to, failure, correlation_id: cid }); }
  return r.changes > 0;
});
const verify = (raw, header) => {
  const p = Object.fromEntries(String(header || '').split(',').map((x) => x.trim().split('=')));
  const t = Number(p.t);
  if (!t || !p.v1) throw new HttpError(401, 'BAD_SIGNATURE', 'Missing or malformed X-Signature');
  const exp = crypto.createHmac('sha256', SECRET).update(`${t}.${raw}`).digest('hex');
  if (p.v1.length !== exp.length || !crypto.timingSafeEqual(Buffer.from(p.v1), Buffer.from(exp))) throw new HttpError(401, 'BAD_SIGNATURE', 'Signature does not match');
  if (Math.abs(Date.now() / 1000 - t) > 300) throw new HttpError(401, 'STALE_EVENT', 'Outside the 5 minute window');
};
serve(Number(process.env.PORT || 4103), {
  'POST /internal/checkout': async ({ body, headers, cid }) => {
    internalOnly(headers);
    const b = z.object({ user_id: z.string(), reservation_id: z.string(), idem_key: z.string().min(1).max(100) }).parse(body);
    const hash = crypto.createHash('sha256').update(b.reservation_id).digest('hex');
    const existing = db.prepare('SELECT * FROM orders WHERE user_id = ? AND idem_key = ?').get(b.user_id, b.idem_key);
    if (existing) { if (existing.request_hash !== hash) throw new HttpError(422, 'IDEMPOTENCY_KEY_REUSED', 'Key used with a different reservation'); return view(existing); }
    const byRes = db.prepare('SELECT * FROM orders WHERE reservation_id = ?').get(b.reservation_id);
    if (byRes) throw new HttpError(409, 'ALREADY_CHECKED_OUT', 'This reservation already has an order', { order_id: byRes.id });
    const res = await call(INV, 'GET', `/internal/reservations/${b.reservation_id}`, null, cid);
    if (res.status !== 200 || res.body.user_id !== b.user_id) throw new HttpError(404, 'NO_RESERVATION', 'No such reservation for you');
    if (res.body.status !== 'RESERVED') throw new HttpError(409, 'RESERVATION_EXPIRED', `Reservation is ${res.body.status}`);
    const id = `ord_${crypto.randomBytes(8).toString('hex')}`;
    const amount = 999 * res.body.qty;
    try {
      db.tx(() => {
        db.prepare("INSERT INTO orders VALUES (?,?,?,?,?,?,?,'PENDING_PAYMENT',?,?,NULL,NULL,?,?,?)").run(id, b.user_id, b.reservation_id, res.body.store_id, res.body.product_id, res.body.qty, amount, b.idem_key, hash, cid, Date.now(), Date.now());
        bus.enqueue(db, 'orders', res.body.product_id, 'order.pending_payment', { order_id: id, user_id: b.user_id, correlation_id: cid });
      });
    } catch (e) { // a parallel request with the same key or reservation won
      const again = db.prepare('SELECT * FROM orders WHERE (user_id = ? AND idem_key = ?) OR reservation_id = ?').get(b.user_id, b.idem_key, b.reservation_id);
      if (again) return view(again); throw e;
    }
    await call(INV, 'POST', `/internal/reservations/${b.reservation_id}/extend`, { seconds: PAYMENT_TIMEOUT_MS / 1000 + 15 }, cid).catch(() => null);
    const pay = await call(PAY, 'POST', '/internal/charge', { order_id: id, amount }, cid).catch((e) => ({ status: 0, body: { error: e.message } }));
    if (pay.status >= 300) { await compensate(id, 'payment_unavailable', cid); throw new HttpError(503, 'PAYMENT_UNAVAILABLE', 'Payment provider unavailable, stock released', { retry_after: 5 }); }
    db.prepare('UPDATE orders SET payment_id = ? WHERE id = ?').run(pay.body.payment_id, id);
    return { __status: 202, __body: view(db.prepare('SELECT * FROM orders WHERE id = ?').get(id)) };
  },
  'POST /internal/payments/webhook': async ({ raw, headers, cid }) => {
    internalOnly(headers);
    verify(raw, headers['x-signature']);
    const e = JSON.parse(raw);
    if (db.prepare("SELECT 1 FROM processed_events WHERE consumer = 'webhook' AND event_id = ?").get(e.id)) return { duplicate: true };
    db.prepare("INSERT OR IGNORE INTO processed_events VALUES ('webhook', ?)").run(e.id);
    const o = db.prepare('SELECT * FROM orders WHERE id = ?').get(e.data?.order_id);
    if (!o) throw new HttpError(404, 'ORDER_NOT_FOUND', 'No such order');
    if (o.status !== 'PENDING_PAYMENT') return { ignored: o.status };
    if (e.type === 'payment.failed') { await compensate(o.id, 'payment_failed', cid); return { processed: true }; }
    if (Number(e.data.amount) !== o.amount) { await compensate(o.id, 'amount_mismatch', cid); return { processed: true }; }
    const c = await call(INV, 'POST', `/internal/reservations/${o.reservation_id}/confirm`, {}, cid).catch(() => ({ status: 0 }));
    if (c.status === 200) setStatus(o.id, 'PENDING_PAYMENT', 'CONFIRMED', null, cid);
    else if (c.status === 409) { setStatus(o.id, 'PENDING_PAYMENT', 'FAILED', 'reservation_lost_refunded', cid); bus.enqueue(db, 'payments', o.id, 'payment.refund_requested', { order_id: o.id, correlation_id: cid }); }
    else throw new HttpError(503, 'INVENTORY_UNAVAILABLE', 'Retry later'); // provider retries the webhook
    return { processed: true };
  },
  'GET /internal/orders/:id': ({ params, headers }) => { internalOnly(headers); const o = db.prepare('SELECT * FROM orders WHERE id = ?').get(params.id); if (!o) throw new HttpError(404, 'ORDER_NOT_FOUND', 'No such order'); return { ...view(o), user_id: o.user_id }; },
  'GET /health': () => ({ ok: true }),
});
const compensate = async (orderId, reason, cid) => {
  const o = db.prepare('SELECT * FROM orders WHERE id = ?').get(orderId);
  await call(INV, 'POST', `/internal/reservations/${o.reservation_id}/release`, { reason }, cid).catch((e) => log.error('release failed', { order_id: orderId, err: e.message, correlation_id: cid }));
  setStatus(orderId, 'PENDING_PAYMENT', 'FAILED', reason, cid);
  log.warn('saga compensated', { order_id: orderId, reason, correlation_id: cid });
};
// Payment timeout: no webhook in time -> compensate.
setInterval(() => {
  for (const o of db.prepare("SELECT id, correlation_id FROM orders WHERE status = 'PENDING_PAYMENT' AND created_at < ?").all(Date.now() - PAYMENT_TIMEOUT_MS)) compensate(o.id, 'payment_timeout', o.correlation_id);
}, 2000).unref();
bus.startRelay(db);
log.info('checkout up');
