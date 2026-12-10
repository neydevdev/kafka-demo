package dev.kafkademo.analytics.dto;

public record SummaryResponse(long orders, long customers, long revenueCents) {}
