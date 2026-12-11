package dev.kafkademo.compare.dto;

public record ReplayComparison(
        ReplaySide kafka, ReplaySide rabbitmqClassic, ReplaySide rabbitmqStream, String takeaway) {}
