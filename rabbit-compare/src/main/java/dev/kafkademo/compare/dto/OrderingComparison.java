package dev.kafkademo.compare.dto;

public record OrderingComparison(
        OrderingSide kafka,
        OrderingSide rabbitmqCompeting,
        OrderingSide rabbitmqSingleActive,
        String takeaway) {}
