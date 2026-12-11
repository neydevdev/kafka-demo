package dev.kafkademo.compare.dto;

public record PubSubComparison(PubSubSide kafka, PubSubSide rabbitmq, String takeaway) {}
