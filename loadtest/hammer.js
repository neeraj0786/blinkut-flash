// Hammer one product at one store: N users race for STOCK units, all go through checkout and the
// (sometimes failing) payment webhook. Reports confirmed vs stock: confirmed must never exceed stock.
// usage: BASE_URL=... node loadtest/hammer.js [users=300] [stock=50]
const BASE = process.env.BASE_URL || 'http://localhost:8080';
const [N, STOCK] = [Number(process.argv[2] || 300), Number(process.argv[3] || 50)];
const j = async (m, p, b, t, h = {}) => { const r = await fetch(BASE + p, { method: m, headers: { 'content-type': 'application/json', ...(t ? { authorization: `Bearer ${t}` } : {}), ...h }, body: b ? JSON.stringify(b) : undefined }); return { s: r.status, b: await r.json().catch(() => ({})) }; };
(async () => {
  const product = `P-HAMMER-${Date.now()}`;
  const { b: setup } = await j('POST', '/api/eval/setup', { store_id: 'S777', product_id: product, stock: STOCK, users: N });
  const t0 = Date.now(); const codes = {}; const orders = [];
  await Promise.all(setup.users.map(async (u, i) => {
    for (let attempt = 0; attempt < 5; attempt++) {
      const r = await j('POST', '/api/cart/reserve', { store_id: 'S777', product_id: product, qty: 1 }, u.token);
      codes[r.s] = (codes[r.s] || 0) + 1;
      if (r.s === 429) { await new Promise((s) => setTimeout(s, 300 + Math.random() * 700)); continue; }
      if (r.s === 201) { const c = await j('POST', '/api/checkout', { reservation_id: r.b.reservation_id }, u.token, { 'idempotency-key': `h-${i}` }); if (c.b.id) orders.push([c.b.id, u.token]); }
      break;
    }
  }));
  const ms = Date.now() - t0;
  await new Promise((s) => setTimeout(s, 12000));
  const st = {}; for (const [id, t] of orders) { const o = await j('GET', `/api/orders/${id}`, null, t); st[o.b.status] = (st[o.b.status] || 0) + 1; }
  const cat = (await j('GET', '/api/stores/S777/products')).b.products?.find((p) => p.product_id === product);
  console.log(JSON.stringify({ users: N, stock: STOCK, reserve_codes: codes, orders: orders.length, order_status: st, oversold: Math.max(0, (st.CONFIRMED || 0) - STOCK), catalog_available: cat?.available, burst_ms: ms }));
  process.exit(0);
})();
