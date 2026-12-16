# Architecture

```
client ──► gateway :8080  (JWT, token-bucket rate limit, waiting room per flash product, correlation ids)
             │            │                       │                         │
             ▼            ▼                       ▼                         ▼
          catalog      inventory               checkout ◄── webhook ──  payments (mock)
          read model   stock + reservations    orders + saga             delayed, signed,
          + Redis      (own SQLite)            (own SQLite)              failing, duplicated
          cache          │ outbox                │ outbox
             ▲           ▼                       ▼
             └──── Redis Streams (ev:inventory:N, ev:orders:N, partitioned by product) ──► notifier
                   + capped log stream + RED metrics per service and minute ──► dashboard, AI ops copilot
```

## Consistency model
Inventory is the only writer of stock. A reservation is one conditional `UPDATE stock SET available = available - q WHERE available >= q` in a transaction with the reservation row and the outbox row, so stock can't go below zero and events can't be lost or invented (no dual writes). Everything else is eventually consistent from events: the catalog lags by about 100 ms (relay poll) and never blocks checkout.

## Saga
reserve → checkout (holds the reservation for the payment window) → payment → confirm. Compensation: payment failed, amount mismatch or timeout → release; reservation lost after payment → FAILED plus a refund event. Idempotency: checkout by (user, Idempotency-Key) and unique reservation, webhooks by event id, confirm and release are no-ops when repeated.

## Events
At-least-once from the outbox; consumers dedupe by event id in their own DB, in the same transaction as their change; failures go to `dlq:<group>`. Ordering per product from partitioning plus a version check in the read model. Replay: inventory re-emits current stock.

## Spike protection
Per-user token bucket (10/s, burst 20), a waiting room capping in-flight reserves per product (429 with Retry-After and position), service timeouts with 503 and Retry-After (backpressure), catalog served from cache or the last snapshot if the catalog service is slow.

## What breaks first at 10x
SQLite in the inventory service (one writer). Next step: Postgres per service, shard stock rows by store, Redis Lua for the hot product's counter with the DB as the ledger, and horizontal gateways.
