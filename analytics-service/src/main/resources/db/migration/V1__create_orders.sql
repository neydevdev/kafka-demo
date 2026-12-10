-- One row per OrderPlaced event. The primary key makes re-processing an event a no-op,
-- and source_partition/source_offset say exactly which rows a replay must rebuild.
CREATE TABLE analytics.orders (
    order_id         VARCHAR(64)  PRIMARY KEY,
    customer_id      VARCHAR(64)  NOT NULL,
    total_cents      BIGINT       NOT NULL,
    occurred_at      TIMESTAMPTZ  NOT NULL,
    source_partition INTEGER      NOT NULL,
    source_offset    BIGINT       NOT NULL
);

CREATE INDEX ix_orders_customer_id ON analytics.orders (customer_id);
CREATE INDEX ix_orders_source_position ON analytics.orders (source_partition, source_offset);
