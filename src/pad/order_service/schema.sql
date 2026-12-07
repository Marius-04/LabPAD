CREATE SCHEMA IF NOT EXISTS orders;

CREATE TABLE IF NOT EXISTS orders.orders (
    order_id        uuid PRIMARY KEY,
    idempotency_key text        NOT NULL UNIQUE,
    request_hash    text        NOT NULL,
    customer_id     text        NOT NULL,
    items           jsonb       NOT NULL,
    status          text        NOT NULL,
    version         integer     NOT NULL,
    correlation_id  text        NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);

-- Transactional outbox: written in the same transaction as the state change,
-- published asynchronously by the relay (at-least-once).
CREATE TABLE IF NOT EXISTS orders.outbox (
    id               bigserial   PRIMARY KEY,
    message_id       uuid        NOT NULL UNIQUE,
    routing_key      text        NOT NULL,
    correlation_id   text        NOT NULL,
    body             jsonb       NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT now(),
    published_at     timestamptz,
    publish_attempts integer     NOT NULL DEFAULT 0,
    last_error       text
);

CREATE INDEX IF NOT EXISTS outbox_unpublished_idx ON orders.outbox (id) WHERE published_at IS NULL;

-- increment 3: prices come from the Catalog Service
ALTER TABLE orders.orders ADD COLUMN IF NOT EXISTS total_cents integer;
