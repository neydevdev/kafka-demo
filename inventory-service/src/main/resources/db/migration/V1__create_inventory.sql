-- One row per event ever processed. Inserting the eventId in the same transaction as the
-- reservation makes the consumer idempotent: a redelivered event hits the primary key and is skipped.
CREATE TABLE inventory.processed_events (
    event_id      VARCHAR(64)  PRIMARY KEY,
    order_id      VARCHAR(64)  NOT NULL,
    processed_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TABLE inventory.reservations (
    sku    VARCHAR(64)  PRIMARY KEY,
    units  BIGINT       NOT NULL
);
