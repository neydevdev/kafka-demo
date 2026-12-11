package dev.kafkademo.payment.dto;

/** Payments this instance published since it started. */
public record PaymentsSummaryResponse(long approved, long declined) {}
