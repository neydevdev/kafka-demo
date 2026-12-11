package dev.kafkademo.streams.dto;

import java.time.Instant;

public record CountryWindowResponse(
        String country, Instant windowStart, Instant windowEnd, long orders, long revenueCents) {}
