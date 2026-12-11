package dev.kafkademo.dlq.dto;

import java.time.Instant;

/**
 * One record in the dead-letter topic, with the headers Spring Kafka added when it gave up: where
 * the event came from and the exception that stopped it. {@code payload} is the event as JSON, or
 * null when the bytes are not valid Avro.
 */
public record DeadLetterResponse(
        int partition,
        long offset,
        String key,
        Instant deadLetteredAt,
        String originalTopic,
        Integer originalPartition,
        Long originalOffset,
        String exception,
        String reason,
        boolean decodable,
        String payload,
        DeadLetterStatus status) {}
