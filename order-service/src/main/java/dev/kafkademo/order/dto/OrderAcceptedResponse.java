package dev.kafkademo.order.dto;

/** Where the OrderPlaced event landed: the partition follows from the key, the offset from it. */
public record OrderAcceptedResponse(
        String orderId,
        String eventId,
        String customerId,
        String topic,
        int partition,
        long offset) {}
