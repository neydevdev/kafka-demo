package dev.kafkademo.inventory.service;

import dev.kafkademo.events.avro.OrderItem;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.inventory.dto.ReservationsResponse;
import dev.kafkademo.inventory.exception.InvalidOrderException;
import dev.kafkademo.inventory.failure.FailureSimulator;
import dev.kafkademo.inventory.repository.InventoryRepository;
import java.util.concurrent.atomic.LongAdder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Reserves stock exactly once per event. Kafka delivers at least once, so the same event can arrive
 * again after a crash, a rebalance or a producer resend. The eventId goes into processed_events in
 * the same transaction as the reservation: either both are written or neither, and a second
 * delivery finds the eventId and changes nothing.
 */
@Service
public class InventoryService {

    private final InventoryRepository repository;
    private final FailureSimulator failureSimulator;
    private final int maxUnitsPerLine;
    private final LongAdder duplicatesSkipped = new LongAdder();
    private final LongAdder deadLettered = new LongAdder();

    public InventoryService(
            InventoryRepository repository,
            FailureSimulator failureSimulator,
            @Value("${app.inventory.max-units-per-line}") int maxUnitsPerLine) {
        this.repository = repository;
        this.failureSimulator = failureSimulator;
        this.maxUnitsPerLine = maxUnitsPerLine;
    }

    @Transactional
    public ReserveOutcome reserve(OrderPlaced order) {
        failureSimulator.beforeProcessing(order.getEventId());
        validate(order);
        if (!repository.markProcessed(order.getEventId(), order.getOrderId())) {
            duplicatesSkipped.increment();
            return ReserveOutcome.DUPLICATE_SKIPPED;
        }
        for (OrderItem item : order.getItems()) {
            repository.addUnits(item.getSku(), item.getQuantity());
        }
        return ReserveOutcome.RESERVED;
    }

    /** Called when an event reaches the dead-letter topic: its stock was never reserved. */
    public void recordDeadLetter() {
        deadLettered.increment();
    }

    @Transactional(readOnly = true)
    public ReservationsResponse reservations() {
        return new ReservationsResponse(
                repository.processedEvents(),
                duplicatesSkipped.sum(),
                deadLettered.sum(),
                repository.unitsBySku());
    }

    private void validate(OrderPlaced order) {
        for (OrderItem item : order.getItems()) {
            if (item.getQuantity() > maxUnitsPerLine) {
                throw new InvalidOrderException(
                        "Order "
                                + order.getOrderId()
                                + " asks for "
                                + item.getQuantity()
                                + " units of "
                                + item.getSku()
                                + ", more than the limit of "
                                + maxUnitsPerLine);
            }
        }
    }
}
