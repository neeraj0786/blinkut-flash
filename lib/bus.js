// Event backbone on Redis Streams. Producers only write to their own outbox table inside the
// business transaction; a relay publishes outbox rows (at least once). Consumers use groups,
// dedupe by event id in their own DB (idempotent), and ack after processing. Ordering per product
// comes from partitioning: stream "<name>:<hash(key) % P>", one consumer per partition.
const crypto = require('node:crypto');
const { redis, connect } = require('./redis');
const log = require('./log');
const PARTITIONS = 4;
const part = (key) => parseInt(crypto.createHash('md5').update(String(key)).digest('hex').slice(0, 8), 16) % PARTITIONS;
const streamFor = (name, key) => `ev:${name}:${part(key)}`;

const enqueue = (db, stream, key, type, payload) =>
  db.prepare('INSERT INTO outbox (stream, key, type, payload, created_at) VALUES (?,?,?,?,?)').run(stream, String(key), type, JSON.stringify(payload), Date.now());

const startRelay = (db) => {
  const tick = async () => {
    const rows = db.prepare('SELECT * FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT 200').all();
    for (const r of rows) {
      const event = { id: `${process.env.SERVICE}-${r.id}`, type: r.type, key: r.key, at: r.created_at, payload: JSON.parse(r.payload) };
      await redis.xadd(streamFor(r.stream, r.key), 'MAXLEN', '~', 200000, '*', 'e', JSON.stringify(event));
      db.prepare('UPDATE outbox SET published_at = ? WHERE id = ?').run(Date.now(), r.id);
    }
    setTimeout(tick, rows.length ? 0 : 100);
  };
  tick().catch((e) => log.error('relay failed', { err: e.message }));
};

// handler(event) must be idempotent; processed ids are stored in the consumer's own DB.
const consume = async (db, name, group, handler) => {
  for (let p = 0; p < PARTITIONS; p++) {
    const stream = `ev:${name}:${p}`;
    await redis.xgroup('CREATE', stream, group, '0', 'MKSTREAM').catch(() => null);
    const conn = connect();
    const loop = async () => {
      for (;;) {
        // Pending (unacked) messages first, so a crash replays them.
        for (const id of ['0', '>']) {
          const res = await conn.xreadgroup('GROUP', group, `${group}-${p}`, 'COUNT', 100, 'BLOCK', id === '>' ? 2000 : 1, 'STREAMS', stream, id);
          for (const [, entries] of res || []) for (const [msgId, fields] of entries) {
            const event = JSON.parse(fields[1]);
            const seen = db.prepare('SELECT 1 FROM processed_events WHERE consumer = ? AND event_id = ?').get(group, event.id);
            if (!seen) {
              try {
                db.tx(() => { handler(event); db.prepare('INSERT INTO processed_events VALUES (?,?)').run(group, event.id); });
              } catch (e) { log.error('consumer failed', { group, event_id: event.id, err: e.message, correlation_id: event.payload?.correlation_id }); await dlq(group, event, e); }
            }
            await conn.xack(stream, group, msgId);
          }
        }
      }
    };
    loop().catch((e) => log.error('consumer loop stopped', { group, err: e.message }));
  }
};
const dlq = (group, event, e) => redis.xadd(`dlq:${group}`, '*', 'e', JSON.stringify({ event, error: e.message, at: Date.now() }));
module.exports = { enqueue, startRelay, consume, PARTITIONS, streamFor };
