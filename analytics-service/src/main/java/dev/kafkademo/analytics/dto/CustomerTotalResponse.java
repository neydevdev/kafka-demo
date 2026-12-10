package dev.kafkademo.analytics.dto;

public record CustomerTotalResponse(String customerId, long orders, long totalCents) {}
