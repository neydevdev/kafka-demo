package dev.kafkademo.order.dto;

import java.util.List;

/** Every copy has the same key, so all of them sit in one partition at consecutive offsets. */
public record DuplicatesSentResponse(
        String orderId, String eventId, String customerId, int partition, List<Long> offsets) {

    public DuplicatesSentResponse {
        offsets = List.copyOf(offsets);
    }
}
