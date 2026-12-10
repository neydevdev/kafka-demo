package dev.kafkademo.inventory.dto;

import java.util.Collections;
import java.util.SortedMap;
import java.util.TreeMap;

/** Units reserved per SKU by this instance since it started. */
public record ReservationsResponse(long ordersReserved, SortedMap<String, Long> unitsBySku) {

    public ReservationsResponse {
        unitsBySku = Collections.unmodifiableSortedMap(new TreeMap<>(unitsBySku));
    }
}
