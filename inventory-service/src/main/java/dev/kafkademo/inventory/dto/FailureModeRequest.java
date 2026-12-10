package dev.kafkademo.inventory.dto;

import dev.kafkademo.inventory.failure.FailureMode;
import jakarta.validation.constraints.NotNull;

public record FailureModeRequest(
        @NotNull(message = "mode must be OFF, TRANSIENT or ALWAYS_FAIL") FailureMode mode) {}
