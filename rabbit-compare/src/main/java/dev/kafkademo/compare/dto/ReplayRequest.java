package dev.kafkademo.compare.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;

public record ReplayRequest(
        @Min(value = 1, message = "messages must be at least 1")
                @Max(value = 10_000, message = "messages must be at most 10000")
                int messages) {}
