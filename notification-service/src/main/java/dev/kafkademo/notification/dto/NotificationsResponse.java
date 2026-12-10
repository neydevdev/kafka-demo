package dev.kafkademo.notification.dto;

/** Confirmations sent by this instance, and the simulated time each one takes. */
public record NotificationsResponse(long sent, long delayMillis) {}
