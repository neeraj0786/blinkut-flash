// Catalog read service (CQRS): its own read model, fed by inventory events, cached in Redis and
// invalidated on every change. It never calls inventory, so it stays up when inventory is slow.
process.env.SERVICE = 'catalog';
const { open } = require('../lib/db');
const { serve, internalOnly } = require('../lib/http');
const { redis } = require('../lib/redis');
const bus = require('../lib/bus');
const log = require('../lib/log');
const db = open('catalog', `CREATE TABLE IF NOT EXISTS products (store_id TEXT, product_id TEXT, name TEXT, price INTEGER, available INTEGER DEFAULT 0, version INTEGER DEFAULT 0,
  flash INTEGER DEFAULT 1, updated_at INTEGER, PRIMARY KEY (store_id, product_id));`);
const NAMES = ['iPhone Mini', 'Smart Watch', 'Air Fryer', 'Earbuds Pro', 'Diwali Gift Box', 'Dry Fruit Hamper', 'LED Diya Pack', 'Silk Saree', 'Coffee Maker', 'Gaming Mouse'];
bus.consume(db, 'inventory', 'catalog', (e) => {
  const p = e.payload;
  // Versioned upsert: an older event never overwrites a newer one (ordering per product is also kept by partitioning).
  db.prepare(`INSERT INTO products (store_id, product_id, name, price, available, version, updated_at) VALUES (?,?,?,?,?,?,?)
    ON CONFLICT (store_id, product_id) DO UPDATE SET available = excluded.available, version = excluded.version, updated_at = excluded.updated_at WHERE excluded.version >= products.version`)
    .run(p.store_id, p.product_id, NAMES[Math.abs([...p.product_id].reduce((s, c) => s + c.charCodeAt(0), 0)) % NAMES.length], 999, p.available, p.version, Date.now());
  redis.del(`catalog:${p.store_id}`).catch(() => null);
});
serve(Number(process.env.PORT || 4102), {
  'GET /internal/stores/:store/products': async ({ params, headers }) => {
    internalOnly(headers);
    const key = `catalog:${params.store}`;
    const hit = await redis.get(key).catch(() => null);
    if (hit) return { store_id: params.store, cached: true, products: JSON.parse(hit) };
    const products = db.prepare('SELECT product_id, name, price, available, flash, updated_at FROM products WHERE store_id = ? ORDER BY product_id').all(params.store)
      .map((p) => ({ ...p, flash: !!p.flash, in_stock: p.available > 0, updated_at: new Date(p.updated_at).toISOString() }));
    await redis.set(key, JSON.stringify(products), 'EX', 30).catch(() => null);
    return { store_id: params.store, cached: false, products };
  },
  'POST /internal/rebuild': ({ headers }) => { internalOnly(headers); db.exec('DELETE FROM products'); return { cleared: true, note: 'ask inventory to replay' }; },
  'GET /health': () => ({ ok: true }),
});
log.info('catalog up');
