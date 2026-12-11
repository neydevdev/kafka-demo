package dev.kafkademo.order.dto;

/** Where the customer record landed in the compacted topic. */
public record CustomerPublishedResponse(
        String customerId, String name, String country, String tier, int partition, long offset) {}
