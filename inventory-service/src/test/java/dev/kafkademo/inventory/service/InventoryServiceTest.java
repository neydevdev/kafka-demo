package dev.kafkademo.inventory.service;

import static org.assertj.core.api.Assertions.assertThat;

import dev.kafkademo.events.avro.OrderItem;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.inventory.controller.InventoryController;
import dev.kafkademo.inventory.dto.ReservationsResponse;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class InventoryServiceTest {

    private final InventoryService service = new InventoryService();

    @Test
    void reservesUnitsPerSku() {
        service.reserve(order("ord-1", item("SKU-1", 2), item("SKU-2", 1)));
        service.reserve(order("ord-2", item("SKU-1", 3)));

        ReservationsResponse reservations = new InventoryController(service).reservations();

        assertThat(reservations.ordersReserved()).isEqualTo(2);
        assertThat(reservations.unitsBySku()).containsEntry("SKU-1", 5L).containsEntry("SKU-2", 1L);
    }

    private static OrderPlaced order(String orderId, OrderItem... items) {
        return OrderPlaced.newBuilder()
                .setEventId("evt-" + orderId)
                .setOccurredAt(Instant.parse("2026-12-10T12:00:00Z"))
                .setOrderId(orderId)
                .setCustomerId("cust-1")
                .setItems(List.of(items))
                .setTotalCents(0)
                .build();
    }

    private static OrderItem item(String sku, int quantity) {
        return OrderItem.newBuilder()
                .setSku(sku)
                .setQuantity(quantity)
                .setUnitPriceCents(0)
                .build();
    }
}
