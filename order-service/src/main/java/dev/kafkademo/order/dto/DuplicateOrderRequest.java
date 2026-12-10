package dev.kafkademo.order.dto;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

/**
 * Publishes one OrderPlaced event {@code copies} times with the same eventId, as a producer that
 * retries after a lost acknowledgement or an outbox relay that restarts would.
 */
public record DuplicateOrderRequest(
        @NotNull(message = "order must not be null") @Valid CreateOrderRequest order,
        @Min(value = 2, message = "copies must be at least 2")
                @Max(value = 10, message = "copies must be at most 10")
                int copies) {}
