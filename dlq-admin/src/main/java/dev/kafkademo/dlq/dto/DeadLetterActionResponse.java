package dev.kafkademo.dlq.dto;

/** What happened to a dead letter. The target fields are set only for a replay. */
public record DeadLetterActionResponse(
        int partition,
        long offset,
        DeadLetterStatus status,
        String targetTopic,
        Integer targetPartition,
        Long targetOffset) {}
