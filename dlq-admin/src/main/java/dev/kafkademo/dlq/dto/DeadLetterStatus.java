package dev.kafkademo.dlq.dto;

public enum DeadLetterStatus {
    PENDING,
    REPLAYED,
    DISCARDED
}
