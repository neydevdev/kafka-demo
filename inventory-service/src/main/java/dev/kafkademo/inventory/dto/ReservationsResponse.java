package dev.kafkademo.inventory.dto;

import java.util.Collections;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * Inventory state in Postgres. {@code ordersReserved} counts distinct events processed; {@code
 * duplicatesSkipped} counts redeliveries this instance recognised and ignored, and {@code
 * deadLettered} the events this instance saw arrive in the dead-letter topic, since it started.
 */
public record ReservationsResponse(
        long ordersReserved,
        long duplicatesSkipped,
        long deadLettered,
        SortedMap<String, Long> unitsBySku) {

    public ReservationsResponse {
        unitsBySku = Collections.unmodifiableSortedMap(new TreeMap<>(unitsBySku));
    }
}
