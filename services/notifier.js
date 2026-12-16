// Notification worker: consumes order events (idempotently) and "sends" a push per status change.
process.env.SERVICE = 'notifier';
const { open } = require('../lib/db');
const bus = require('../lib/bus');
const log = require('../lib/log');
const db = open('notifier', 'CREATE TABLE IF NOT EXISTS sent (order_id TEXT, status TEXT, at INTEGER, PRIMARY KEY (order_id, status));');
bus.consume(db, 'orders', 'notifier', (e) => {
  if (!e.payload?.order_id) return;
  const r = db.prepare('INSERT OR IGNORE INTO sent VALUES (?,?,?)').run(e.payload.order_id, e.payload.status || e.type, Date.now());
  if (r.changes) log.info('push sent', { order_id: e.payload.order_id, status: e.payload.status, correlation_id: e.payload.correlation_id });
});
log.info('notifier up');
