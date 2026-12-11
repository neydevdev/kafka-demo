package dev.kafkademo.compare.dto;

import java.util.List;

/**
 * One message that always fails, retried through RabbitMQ's TTL wait queue until it is parked.
 * attemptsAtMs holds when each attempt started, counted from publish.
 */
public record RetryComparison(
        int maxAttempts,
        long retryDelayMs,
        List<Long> attemptsAtMs,
        boolean parked,
        long parkedAtMs,
        String kafkaEquivalent,
        String takeaway) {

    public RetryComparison {
        attemptsAtMs = List.copyOf(attemptsAtMs);
    }
}
