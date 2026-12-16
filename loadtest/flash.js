// k6 flash-sale test: many users race for one product; reports RPS, p95, errors and oversell.
// k6 run -e BASE=https://... -e STOCK=500 -e USERS=300 loadtest/flash.js
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter } from 'k6/metrics';
// 409 (sold out) and 429 (waiting room, rate limit) are correct answers in a flash sale, not failures.
http.setResponseCallback(http.expectedStatuses({ min: 200, max: 299 }, 409, 429));
const BASE = __ENV.BASE || 'http://localhost:8080';
const reserved = new Counter('reserved'); const soldOut = new Counter('sold_out'); const limited = new Counter('limited');
export const options = { scenarios: { flash: { executor: 'constant-vus', vus: Number(__ENV.USERS || 300), duration: __ENV.DURATION || '60s' } }, thresholds: { http_req_failed: ['rate<0.02'] } };
export function setup() {
  const r = http.post(`${BASE}/api/eval/setup`, JSON.stringify({ store_id: 'S001', product_id: 'P-FLASH', stock: Number(__ENV.STOCK || 500), users: Number(__ENV.USERS || 300) }), { headers: { 'content-type': 'application/json' } });
  return r.json();
}
export default function (data) {
  const u = data.users[(__VU - 1) % data.users.length];
  const h = { headers: { 'content-type': 'application/json', authorization: `Bearer ${u.token}` } };
  http.get(`${BASE}/api/stores/S001/products`);
  const r = http.post(`${BASE}/api/cart/reserve`, JSON.stringify({ store_id: 'S001', product_id: 'P-FLASH', qty: 1 }), h);
  if (r.status === 201) {
    reserved.add(1);
    const c = http.post(`${BASE}/api/checkout`, JSON.stringify({ reservation_id: r.json('reservation_id') }), { headers: { ...h.headers, 'idempotency-key': `${__VU}-${__ITER}` } });
    check(c, { 'checkout accepted': (x) => x.status === 202 || x.status === 200 });
  } else if (r.status === 409) soldOut.add(1); else if (r.status === 429) limited.add(1);
  sleep(0.2);
}
export function teardown() {
  sleep(20); // let webhooks land
  const p = http.get(`${BASE}/api/stores/S001/products`).json('products').find((x) => x.product_id === 'P-FLASH');
  console.log(`final available=${p.available} (never below 0 means no oversell)`);
}
