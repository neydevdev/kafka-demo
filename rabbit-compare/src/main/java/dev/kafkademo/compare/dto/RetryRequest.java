package dev.kafkademo.compare.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;

public record RetryRequest(
        @Min(value = 2, message = "maxAttempts must be at least 2")
                @Max(value = 6, message = "maxAttempts must be at most 6")
                int maxAttempts) {}
