package dev.kafkademo.analytics.dto;

import jakarta.validation.constraints.NotNull;
import java.time.Instant;

/** {@code timestamp} is required when {@code from} is TIMESTAMP, and ignored otherwise. */
public record ReplayRequest(
        @NotNull(message = "from must be BEGINNING or TIMESTAMP") ReplayFrom from,
        Instant timestamp) {}
