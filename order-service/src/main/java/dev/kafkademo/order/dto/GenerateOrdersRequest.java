package dev.kafkademo.order.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;

/** Sends {@code count} orders spread round-robin over {@code customers} distinct customer keys. */
public record GenerateOrdersRequest(
        @Min(value = 1, message = "count must be at least 1")
                @Max(value = 10_000, message = "count must be at most 10000")
                int count,
        @Min(value = 1, message = "customers must be at least 1")
                @Max(value = 1_000, message = "customers must be at most 1000")
                int customers) {}
