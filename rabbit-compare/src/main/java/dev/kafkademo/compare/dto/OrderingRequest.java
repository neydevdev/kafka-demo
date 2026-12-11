package dev.kafkademo.compare.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;

public record OrderingRequest(
        @Min(value = 1, message = "keys must be at least 1")
                @Max(value = 100, message = "keys must be at most 100")
                int keys,
        @Min(value = 1, message = "messagesPerKey must be at least 1")
                @Max(value = 1000, message = "messagesPerKey must be at most 1000")
                int messagesPerKey,
        @Min(value = 1, message = "consumers must be at least 1")
                @Max(value = 8, message = "consumers must be at most 8")
                int consumers) {}
