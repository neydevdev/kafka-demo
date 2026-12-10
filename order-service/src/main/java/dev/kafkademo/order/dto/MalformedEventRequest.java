package dev.kafkademo.order.dto;

import jakarta.validation.constraints.NotBlank;

/** The key decides the partition the bad record lands on, like any other order. */
public record MalformedEventRequest(
        @NotBlank(message = "customerId must not be blank") String customerId) {}
