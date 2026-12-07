# Contracts

| Contract | File | Version |
|---|---|---|
| HTTP API of the Order Service | [http/orders-api.v1.yaml](http/orders-api.v1.yaml) | 1.0.0 |
| Order events (`orders.events` exchange) | [messages/order-event.v1.schema.json](messages/order-event.v1.schema.json) | schemaVersion 1 |

## Message routing

| messageType | routing key | consumers |
|---|---|---|
| `order.created` | `order.created` | inventory, notifications |
| `order.cancelled` | `order.cancelled` | inventory, notifications |

AMQP properties set on every message: `message_id` = `messageId`, `correlation_id` = `correlationId`,
`type` = `messageType`, `content_type=application/json`, `delivery_mode=persistent`.

## Compatibility rules

1. **Additive changes** (new optional field) stay in the same `schemaVersion`. Consumers ignore unknown fields
   (tested in `tests/contract`).
2. **Breaking changes** (removing/renaming a field, changing a type or meaning) need a new `schemaVersion`
   and a new schema file. During migration the producer publishes both versions, or consumers are upgraded first.
3. A consumer receiving a `schemaVersion` it does not know treats the message as **non-retryable**
   and sends it to its DLQ with `x-error-code=UNSUPPORTED_SCHEMA_VERSION`.

## Error semantics (consumer side)

| Class | Examples | Action |
|---|---|---|
| Permanent | invalid JSON, schema violation, unknown version | no retry → DLQ immediately |
| Transient | DB unavailable, timeout | retry with backoff + jitter, max `len(RETRY_DELAYS_MS)` retries → DLQ |
| Process crash | consumer dies mid-processing | broker redelivers (no ACK); quorum-queue `x-delivery-limit` stops crash loops → DLQ |

DLQ messages carry headers `x-error-code`, `x-error-message`, `x-attempts`, `x-failed-by`.
