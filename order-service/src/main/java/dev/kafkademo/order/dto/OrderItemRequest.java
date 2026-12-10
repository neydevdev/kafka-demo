package dev.kafkademo.order.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;

public record OrderItemRequest(
        @NotBlank(message = "sku must not be blank") String sku,
        @Positive(message = "quantity must be positive") int quantity,
        @PositiveOrZero(message = "unitPriceCents must not be negative") long unitPriceCents) {}
