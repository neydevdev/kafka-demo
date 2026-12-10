package dev.kafkademo.order.dto;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import java.util.List;

/** {@code customerId} becomes the message key, so it decides the partition. */
public record CreateOrderRequest(
        @NotBlank(message = "customerId must not be blank") String customerId,
        @NotEmpty(message = "items must not be empty") List<@Valid OrderItemRequest> items) {}
