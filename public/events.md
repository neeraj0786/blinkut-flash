# Event schemas (Redis Streams)

Every event: `{ "id": "<service>-<outbox id>", "type", "key", "at": <ms>, "payload": {...} }`. Streams are partitioned by key: `ev:<topic>:<hash(key) % 4>`, so events for one product stay in order. Delivery is at least once; consumers dedupe by `id`.

| Topic | Type | Key | Payload |
|---|---|---|---|
| inventory | stock.changed | `<store_id>:<product_id>` | store_id, product_id, available, reserved, sold, version, cause (reserved, confirmed, released:ttl, released:payment_failed, seeded, replay), correlation_id |
| orders | order.pending_payment | product_id | order_id, user_id, correlation_id |
| orders | order.confirmed / order.failed | product_id | order_id, user_id, status, failure, correlation_id |
| payments | payment.refund_requested | order_id | order_id, correlation_id |

Producers write events to their own `outbox` table in the same transaction as the state change; a relay publishes them. Consumers: catalog (read model, cache invalidation), notifier (pushes). Failed handling goes to `dlq:<group>`. Replay: `POST inventory /internal/replay` re-emits current stock; catalog can also rebuild from the stream with a new consumer group.
