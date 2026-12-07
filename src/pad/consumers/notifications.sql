CREATE SCHEMA IF NOT EXISTS notifications;

CREATE TABLE IF NOT EXISTS notifications.processed_messages (
    message_id     uuid        PRIMARY KEY,
    message_type   text        NOT NULL,
    correlation_id text,
    outcome        text,
    processed_at   timestamptz NOT NULL DEFAULT now()
);

-- Stands in for "email sent". In increment 2 this becomes a call to an external service.
CREATE TABLE IF NOT EXISTS notifications.sent (
    id          bigserial   PRIMARY KEY,
    order_id    uuid        NOT NULL,
    customer_id text,
    kind        text        NOT NULL,
    message_id  uuid        NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- increment 2: link to the remote delivery
ALTER TABLE notifications.sent ADD COLUMN IF NOT EXISTS gateway_delivery_id uuid;
ALTER TABLE notifications.sent ADD COLUMN IF NOT EXISTS gateway_replayed boolean;
