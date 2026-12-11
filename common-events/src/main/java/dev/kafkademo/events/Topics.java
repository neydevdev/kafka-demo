package dev.kafkademo.events;

/**
 * Topic names shared by every service.
 *
 * <p>The topics themselves (partitions, retention, compaction) are created by the {@code
 * topic-init} job from {@code docker/kafka/topics.csv}. {@code TopicsTest} fails the build when a
 * constant here is missing from that file.
 */
public final class Topics {

    /** Main event stream, keyed by customerId. 6 partitions, 7 days retention. */
    public static final String ORDERS_PLACED = "orders.placed.v1";

    /** Dead-letter topic for {@link #ORDERS_PLACED}. 30 days retention, replayable. */
    public static final String ORDERS_PLACED_DLT = "orders.placed.v1-dlt";

    /** Payment results, joined with orders by Kafka Streams. 6 partitions, 7 days retention. */
    public static final String PAYMENTS_PROCESSED = "payments.processed.v1";

    /** Latest customer state, compacted. Read as a KTable by Kafka Streams. */
    public static final String CUSTOMERS = "customers.v1";

    /**
     * Kafka Streams output: each order joined with its customer and payment, keyed by orderId.
     * Kafka Connect copies it to Postgres and OpenSearch. 6 partitions, 7 days retention.
     */
    public static final String ORDERS_ENRICHED = "orders.enriched.v1";

    /** Kafka Streams output: approved orders and revenue per country per 1-minute window. */
    public static final String ORDER_STATS = "order-stats.v1";

    /** High-volume topic for the parallelism scenario. 12 partitions, 1 hour retention. */
    public static final String CLICKSTREAM = "clickstream.v1";

    /** Scratch topic with 2 minutes retention, to watch old segments get deleted. */
    public static final String RETENTION_DEMO = "retention-demo.v1";

    private Topics() {}
}
