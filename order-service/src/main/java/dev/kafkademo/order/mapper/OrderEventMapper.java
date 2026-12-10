package dev.kafkademo.order.mapper;

import dev.kafkademo.events.avro.OrderItem;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.order.dto.CreateOrderRequest;
import dev.kafkademo.order.dto.OrderAcceptedResponse;
import dev.kafkademo.order.dto.OrderItemRequest;
import dev.kafkademo.order.service.PublishedEvent;
import java.time.Instant;
import java.util.List;
import org.springframework.stereotype.Component;

/** Plain-Java mapping between REST DTOs and the OrderPlaced event. No side effects. */
@Component
public class OrderEventMapper {

    public OrderPlaced toEvent(
            CreateOrderRequest request, String orderId, String eventId, Instant occurredAt) {
        List<OrderItem> items = request.items().stream().map(this::toItem).toList();
        long totalCents =
                request.items().stream()
                        .mapToLong(item -> item.unitPriceCents() * item.quantity())
                        .sum();
        return OrderPlaced.newBuilder()
                .setEventId(eventId)
                .setOccurredAt(occurredAt)
                .setOrderId(orderId)
                .setCustomerId(request.customerId())
                .setItems(items)
                .setTotalCents(totalCents)
                .build();
    }

    public OrderAcceptedResponse toResponse(OrderPlaced event, PublishedEvent published) {
        return new OrderAcceptedResponse(
                event.getOrderId(),
                event.getEventId(),
                event.getCustomerId(),
                published.topic(),
                published.partition(),
                published.offset());
    }

    private OrderItem toItem(OrderItemRequest item) {
        return OrderItem.newBuilder()
                .setSku(item.sku())
                .setQuantity(item.quantity())
                .setUnitPriceCents(item.unitPriceCents())
                .build();
    }
}
