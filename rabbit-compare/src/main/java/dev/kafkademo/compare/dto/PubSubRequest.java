package dev.kafkademo.compare.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;

public record PubSubRequest(
        @Min(value = 1, message = "messages must be at least 1")
                @Max(value = 10_000, message = "messages must be at most 10000")
                int messages,
        @Min(value = 1, message = "subscribers must be at least 1")
                @Max(value = 5, message = "subscribers must be at most 5")
                int subscribers) {}
