CREATE SCHEMA IF NOT EXISTS inventory;

CREATE TABLE IF NOT EXISTS inventory.processed_messages (
    message_id     uuid        PRIMARY KEY,
    message_type   text        NOT NULL,
    correlation_id text,
    outcome        text,
    processed_at   timestamptz NOT NULL DEFAULT now()
);

-- Last applied version per order: events with orderVersion <= last_version are stale and skipped.
CREATE TABLE IF NOT EXISTS inventory.order_state (
    order_id     uuid        PRIMARY KEY,
    last_version integer     NOT NULL,
    status       text        NOT NULL,
    updated_at   timestamptz NOT NULL DEFAULT now()
);

-- Deliberately NO unique constraint on (order_id, sku): the dedup table is what prevents a
-- duplicate effect, so the crash-before-ACK test really exercises it (see DEDUP=off demo).
CREATE TABLE IF NOT EXISTS inventory.reservations (
    id         bigserial   PRIMARY KEY,
    order_id   uuid        NOT NULL,
    sku        text        NOT NULL,
    quantity   integer     NOT NULL,
    status     text        NOT NULL,
    message_id uuid        NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS reservations_order_idx ON inventory.reservations (order_id);
