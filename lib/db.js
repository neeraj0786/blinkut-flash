// Each service owns its own SQLite file (no shared database between services).
const { DatabaseSync } = require('node:sqlite');
const path = require('node:path');
const open = (name, schema) => {
  const db = new DatabaseSync(path.join(process.env.DATA_DIR || '.', `${name}.db`));
  db.exec('PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 5000;');
  db.exec(schema);
  db.exec(`CREATE TABLE IF NOT EXISTS outbox (id INTEGER PRIMARY KEY AUTOINCREMENT, stream TEXT, key TEXT, type TEXT, payload TEXT, created_at INTEGER, published_at INTEGER);
           CREATE TABLE IF NOT EXISTS processed_events (consumer TEXT, event_id TEXT, PRIMARY KEY (consumer, event_id));`);
  db.tx = (fn) => { db.exec('BEGIN IMMEDIATE'); try { const r = fn(); db.exec('COMMIT'); return r; } catch (e) { db.exec('ROLLBACK'); throw e; } };
  return db;
};
module.exports = { open };
