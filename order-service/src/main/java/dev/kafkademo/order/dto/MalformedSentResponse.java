package dev.kafkademo.order.dto;

public record MalformedSentResponse(String key, String topic, int partition, long offset) {}
