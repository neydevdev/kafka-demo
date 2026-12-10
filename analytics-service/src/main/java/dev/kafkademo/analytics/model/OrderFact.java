package dev.kafkademo.analytics.model;

import java.time.Instant;

/** One row of analytics.orders, with the Kafka position the event was read from. */
public record OrderFact(
        String orderId,
        String customerId,
        long totalCents,
        Instant occurredAt,
        int sourcePartition,
        long sourceOffset) {}
