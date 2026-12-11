package dev.kafkademo.order.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;

/** Publishes customers cust-1 to cust-{count}, the same keys {@code /orders/generate} uses. */
public record SeedCustomersRequest(
        @Min(value = 1, message = "count must be at least 1")
                @Max(value = 1_000, message = "count must be at most 1000")
                int count) {}
