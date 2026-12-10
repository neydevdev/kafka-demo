-- One row per dead letter someone acted on. The primary key makes each action happen once:
-- a second replay of the same record is refused instead of publishing the event twice.
CREATE TABLE dlq.actions (
    dlt_partition      INT         NOT NULL,
    dlt_offset         BIGINT      NOT NULL,
    action             VARCHAR(16) NOT NULL CHECK (action IN ('REPLAYED', 'DISCARDED')),
    target_topic       VARCHAR(255),
    target_partition   INT,
    target_offset      BIGINT,
    acted_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (dlt_partition, dlt_offset)
);
