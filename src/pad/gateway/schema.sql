CREATE SCHEMA IF NOT EXISTS gateway;

-- Each row = one notification actually "sent" by the provider (the remote side effect).
CREATE TABLE IF NOT EXISTS gateway.deliveries (
    delivery_id     uuid        PRIMARY KEY,
    idempotency_key text        UNIQUE,          -- NULL allowed only for v1 callers that send no key
    request_hash    text        NOT NULL,
    api_version     text        NOT NULL,
    customer_id     text        NOT NULL,
    channel         text        NOT NULL,
    template        text        NOT NULL,
    order_id        text,
    correlation_id  text,
    created_at      timestamptz NOT NULL DEFAULT now()
);
