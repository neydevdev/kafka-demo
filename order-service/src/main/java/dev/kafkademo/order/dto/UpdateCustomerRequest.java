package dev.kafkademo.order.dto;

import dev.kafkademo.events.avro.CustomerTier;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

public record UpdateCustomerRequest(
        @NotBlank(message = "name must not be blank") String name,
        @NotNull(message = "country must not be null")
                @Pattern(
                        regexp = "[A-Z]{2}",
                        message = "country must be a 2-letter code such as BR")
                String country,
        @NotNull(message = "tier must be STANDARD or GOLD") CustomerTier tier) {}
