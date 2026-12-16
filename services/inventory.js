// Inventory service: source of truth per store and product. Reserve, confirm and release are single
// conditional UPDATEs inside a transaction with the outbox insert: no oversell, no dual writes.
process.env.SERVICE = 'inventory';
const crypto = require('node:crypto');
const { z } = require('zod');
const { open } = require('../lib/db');
const { serve, HttpError, internalOnly } = require('../lib/http');
const bus = require('../lib/bus');
const log = require('../lib/log');
const db = open('inventory', `
CREATE TABLE IF NOT EXISTS stock (store_id TEXT, product_id TEXT, total INTEGER, available INTEGER, reserved INTEGER DEFAULT 0, sold INTEGER DEFAULT 0,
  version INTEGER DEFAULT 0, PRIMARY KEY (store_id, product_id), CHECK (available >= 0), CHECK (reserved >= 0));
CREATE TABLE IF NOT EXISTS reservations (id TEXT PRIMARY KEY, store_id TEXT, product_id TEXT, qty INTEGER, user_id TEXT, status TEXT, expires_at INTEGER, created_at INTEGER);
CREATE INDEX IF NOT EXISTS res_exp ON reservations (status, expires_at);`);
const DEFAULT_TTL_S = Number(process.env.RESERVATION_TTL_S || 120);
const emit = (s, p, cause, cid) => {
  const row = db.prepare('SELECT * FROM stock WHERE store_id = ? AND product_id = ?').get(s, p);
  bus.enqueue(db, 'inventory', `${s}:${p}`, 'stock.changed', { store_id: s, product_id: p, available: row.available, reserved: row.reserved, sold: row.sold, version: row.version, cause, correlation_id: cid });
};
const bump = 'version = version + 1';
const release = (id, reason, cid) => db.tx(() => {
  const r = db.prepare('SELECT * FROM reservations WHERE id = ?').get(id);
  if (!r) throw new HttpError(404, 'NO_RESERVATION', 'No such reservation');
  if (r.status !== 'RESERVED') return { status: r.status };
  db.prepare("UPDATE reservations SET status = 'RELEASED' WHERE id = ? AND status = 'RESERVED'").run(id);
  db.prepare(`UPDATE stock SET available = available + ?, reserved = reserved - ?, ${bump} WHERE store_id = ? AND product_id = ?`).run(r.qty, r.qty, r.store_id, r.product_id);
  emit(r.store_id, r.product_id, `released:${reason}`, cid);
  return { status: 'RELEASED' };
});
serve(Number(process.env.PORT || 4101), {
  'POST /internal/reserve': ({ body, headers, cid }) => {
    internalOnly(headers);
    const b = z.object({ store_id: z.string(), product_id: z.string(), qty: z.number().int().min(1).max(5), user_id: z.string(), ttl_s: z.number().int().min(2).max(900).optional() }).parse(body);
    return db.tx(() => {
      const r = db.prepare(`UPDATE stock SET available = available - ?, reserved = reserved + ?, ${bump} WHERE store_id = ? AND product_id = ? AND available >= ?`).run(b.qty, b.qty, b.store_id, b.product_id, b.qty);
      if (!r.changes) throw new HttpError(409, 'SOLD_OUT', 'Not enough stock');
      const id = `rsv_${crypto.randomBytes(8).toString('hex')}`;
      const exp = Date.now() + 1000 * (b.ttl_s ?? DEFAULT_TTL_S);
      db.prepare("INSERT INTO reservations VALUES (?,?,?,?,?,'RESERVED',?,?)").run(id, b.store_id, b.product_id, b.qty, b.user_id, exp, Date.now());
      emit(b.store_id, b.product_id, 'reserved', cid);
      return { __status: 201, __body: { reservation_id: id, expires_at: new Date(exp).toISOString() } };
    });
  },
  'GET /internal/reservations/:id': ({ params, headers }) => { internalOnly(headers); const r = db.prepare('SELECT * FROM reservations WHERE id = ?').get(params.id); if (!r) throw new HttpError(404, 'NO_RESERVATION', 'No such reservation'); return r; },
  'POST /internal/reservations/:id/extend': ({ params, headers, body }) => {
    internalOnly(headers);
    const r = db.prepare("UPDATE reservations SET expires_at = MAX(expires_at, ?) WHERE id = ? AND status = 'RESERVED'").run(Date.now() + 1000 * (body.seconds || 60), params.id);
    if (!r.changes) throw new HttpError(409, 'NOT_RESERVED', 'Reservation is no longer held');
    return { extended: true };
  },
  'POST /internal/reservations/:id/confirm': ({ params, headers, cid }) => {
    internalOnly(headers);
    return db.tx(() => {
      const r = db.prepare('SELECT * FROM reservations WHERE id = ?').get(params.id);
      if (!r) throw new HttpError(404, 'NO_RESERVATION', 'No such reservation');
      if (r.status === 'CONFIRMED') return { status: 'CONFIRMED', duplicate: true };
      if (r.status !== 'RESERVED') throw new HttpError(409, 'NOT_RESERVED', `Reservation is ${r.status}`);
      db.prepare("UPDATE reservations SET status = 'CONFIRMED' WHERE id = ?").run(params.id);
      db.prepare(`UPDATE stock SET reserved = reserved - ?, sold = sold + ?, ${bump} WHERE store_id = ? AND product_id = ?`).run(r.qty, r.qty, r.store_id, r.product_id);
      emit(r.store_id, r.product_id, 'confirmed', cid);
      return { status: 'CONFIRMED' };
    });
  },
  'POST /internal/reservations/:id/release': ({ params, headers, body, cid }) => { internalOnly(headers); return release(params.id, body.reason || 'released', cid); },
  'GET /internal/stock/:store/:product': ({ params, headers }) => { internalOnly(headers); return db.prepare('SELECT * FROM stock WHERE store_id = ? AND product_id = ?').get(params.store, params.product) || {}; },
  'POST /internal/seed': ({ body, headers }) => {
    internalOnly(headers);
    const b = z.object({ store_id: z.string(), product_id: z.string(), stock: z.number().int().min(0).max(1e6) }).parse(body);
    db.tx(() => {
      db.prepare('INSERT INTO stock (store_id, product_id, total, available) VALUES (?,?,?,?) ON CONFLICT (store_id, product_id) DO UPDATE SET total = excluded.total, available = excluded.available, reserved = 0, sold = 0, version = version + 1').run(b.store_id, b.product_id, b.stock, b.stock);
      emit(b.store_id, b.product_id, 'seeded');
    });
    return { seeded: true };
  },
  // Replay: re-emit current stock for every product so read models can rebuild.
  'POST /internal/replay': ({ headers }) => { internalOnly(headers); const rows = db.prepare('SELECT store_id, product_id FROM stock').all(); db.tx(() => rows.forEach((r) => emit(r.store_id, r.product_id, 'replay'))); return { replayed: rows.length }; },
  'GET /health': () => ({ ok: true }),
});
// Expired reservations go back to stock.
setInterval(() => {
  for (const r of db.prepare("SELECT id FROM reservations WHERE status = 'RESERVED' AND expires_at < ? LIMIT 500").all(Date.now())) {
    try { release(r.id, 'ttl'); } catch (e) { log.error('ttl release failed', { reservation_id: r.id, err: e.message }); }
  }
}, 1000).unref();
bus.startRelay(db);
log.info('inventory up');
