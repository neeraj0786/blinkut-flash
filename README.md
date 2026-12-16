# Blinkut Flash

Zero-oversell inventory for a festival flash sale. India AI Open Round 2, Software Engineer (Backend), Scale.

- **API base URL:** https://d3bb2ug81mlm6u.cloudfront.net/api ([OpenAPI docs](https://d3bb2ug81mlm6u.cloudfront.net/docs), [event schemas](https://d3bb2ug81mlm6u.cloudfront.net/events))
- **Ops dashboard (RED metrics):** https://d3bb2ug81mlm6u.cloudfront.net/dashboard
- **AI ops copilot:** `POST /api/ops/ask` (admin token from `POST /api/admin/token` with the admin key)

## Services

| Service | Port | Owns |
|---|---|---|
| gateway | 8080 (public) | auth, rate limits, waiting room, correlation ids, ops endpoints |
| inventory | 4101 | stock per store and product, reservations with TTL, outbox |
| catalog | 4102 | read model fed by inventory events, Redis cache |
| checkout | 4103 | orders, the payment saga and its compensation, outbox |
| payments (mock) | 4104 | delayed, signed, sometimes failing and sometimes duplicated webhooks |
| notifier | worker | order notifications from events |

Broker: Redis Streams with consumer groups, partitioned by product. Each service has its own database.

## Flow

`POST /api/cart/reserve` (atomic, TTL 120 s) → `POST /api/checkout` with `Idempotency-Key` (202, PENDING_PAYMENT; the reservation is held for the payment) → payment webhook (signed) → CONFIRMED, or FAILED with the stock released. No webhook in 45 s: released and FAILED. Payment succeeded but the reservation was lost: FAILED and a refund event.

Webhook signature: `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(PAYMENT_WEBHOOK_SECRET, "<t>.<raw body>")>`.

Test hook (`EVAL_MODE=true`): `POST /api/eval/setup` `{store_id, product_id, stock, users}` seeds stock and returns user tokens.

## Load test results (16 Dec 2026, one t3.small shared with other apps)

`k6 run -e BASE=... -e STOCK=500 -e USERS=200 -e DURATION=30s loadtest/flash.js`

| Requests | RPS | p95 | Error rate | Units sold | Oversold |
|---|---|---|---|---|---|
| 8,302 | 161 | 2.51 s | 0.40% | 500 of 500 | 0 |

409 (sold out) and 429 (waiting room) are expected answers, not errors. `loadtest/hammer.js` (300 users, 50 units, one product): 50 reserved, 250 sold out, 46 confirmed, 4 payment failures released back, 0 oversold. At 3,000 RPS this box would not keep up; see ARCHITECTURE.md for what breaks first.

## Run locally

```bash
docker compose up --build     # one container per service plus Redis
# or: REDIS_URL=redis://localhost:6379 JWT_SECRET=x INTERNAL_TOKEN=y PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test EVAL_MODE=true node start.js
```

## Status

| Requirement | Status |
|---|---|
| M1 Services, OpenAPI, event schemas, auth | Done |
| M2 Reserve, confirm, release with TTL, zero oversell | Done |
| M3 Saga with compensation, idempotent | Done |
| M4 Outbox, idempotent consumers, ordering per product, replay | Done |
| M5 Rate limits, waiting room, backpressure, cache, catalog degrades gracefully | Done |
| M6 k6 load test with results | Done (numbers above) |
| M7 Correlated logs, RED metrics, dashboard, AI ops copilot | Done |
| Chaos test, DLQ replay tool | DLQ yes, replay tool no |
| Nearest-store fulfilment, restock suggestions, Helm | Not done |

## AI usage log

Claude Code drafted the stream consumer and the k6 script. I verified oversell safety with the hammer script and k6 (final available exactly 0). AI mistakes I caught: the first reserve read stock and then wrote it, which oversells under load (fixed with one conditional UPDATE); and k6 counted sold-out 409s as failures, which made the error rate look like 38%.
