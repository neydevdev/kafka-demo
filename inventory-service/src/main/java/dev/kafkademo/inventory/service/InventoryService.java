package dev.kafkademo.inventory.service;

import dev.kafkademo.events.avro.OrderItem;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.inventory.dto.ReservationsResponse;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.LongAdder;
import org.springframework.stereotype.Service;

/**
 * Reserves stock per SKU. In-memory on purpose: M1 is about who receives which event, not storage.
 * Durable, idempotent processing arrives with the dedup table in M3.
 */
@Service
public class InventoryService {

    private final ConcurrentMap<String, LongAdder> unitsBySku = new ConcurrentHashMap<>();
    private final LongAdder ordersReserved = new LongAdder();

    public void reserve(OrderPlaced order) {
        for (OrderItem item : order.getItems()) {
            unitsBySku
                    .computeIfAbsent(item.getSku(), sku -> new LongAdder())
                    .add(item.getQuantity());
        }
        ordersReserved.increment();
    }

    public ReservationsResponse reservations() {
        TreeMap<String, Long> units = new TreeMap<>();
        unitsBySku.forEach((sku, count) -> units.put(sku, count.sum()));
        return new ReservationsResponse(ordersReserved.sum(), units);
    }
}
