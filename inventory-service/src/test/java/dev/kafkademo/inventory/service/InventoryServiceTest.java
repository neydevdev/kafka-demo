package dev.kafkademo.inventory.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import dev.kafkademo.events.avro.OrderItem;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.inventory.dto.ReservationsResponse;
import dev.kafkademo.inventory.exception.InvalidOrderException;
import dev.kafkademo.inventory.failure.FailureMode;
import dev.kafkademo.inventory.failure.FailureSimulator;
import dev.kafkademo.inventory.failure.TransientProcessingException;
import dev.kafkademo.inventory.repository.InventoryRepository;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

class InventoryServiceTest {

    private final InventoryRepository repository = mock(InventoryRepository.class);
    private final FailureSimulator failureSimulator = new FailureSimulator();
    private final InventoryService service =
            new InventoryService(repository, failureSimulator, 100);

    @Test
    void reservesEachLineOfANewEvent() {
        when(repository.markProcessed("evt-ord-1", "ord-1")).thenReturn(true);

        ReserveOutcome outcome =
                service.reserve(order("ord-1", item("SKU-1", 2), item("SKU-2", 1)));

        assertThat(outcome).isEqualTo(ReserveOutcome.RESERVED);
        verify(repository).addUnits("SKU-1", 2);
        verify(repository).addUnits("SKU-2", 1);
    }

    @Test
    void skipsAnEventItHasAlreadyProcessed() {
        when(repository.markProcessed("evt-ord-1", "ord-1")).thenReturn(false);

        ReserveOutcome outcome = service.reserve(order("ord-1", item("SKU-1", 2)));

        assertThat(outcome).isEqualTo(ReserveOutcome.DUPLICATE_SKIPPED);
        verify(repository, never()).addUnits(anyString(), anyLong());
        assertThat(service.reservations().duplicatesSkipped()).isEqualTo(1);
    }

    @Test
    void rejectsALineAboveTheLimitBeforeTouchingTheDatabase() {
        assertThatThrownBy(() -> service.reserve(order("ord-1", item("SKU-1", 101))))
                .isInstanceOf(InvalidOrderException.class)
                .hasMessageContaining("101 units of SKU-1");

        verify(repository, never()).markProcessed(anyString(), anyString());
    }

    @Test
    void failsWhenTheSimulatorSaysSo() {
        failureSimulator.setMode(FailureMode.ALWAYS_FAIL);

        assertThatThrownBy(() -> service.reserve(order("ord-1", item("SKU-1", 1))))
                .isInstanceOf(TransientProcessingException.class);

        verify(repository, never()).markProcessed(anyString(), anyString());
    }

    @Test
    void reportsTotalsFromTheDatabaseAndCountersFromThisInstance() {
        when(repository.processedEvents()).thenReturn(7L);
        when(repository.unitsBySku()).thenReturn(new TreeMap<>(Map.of("SKU-1", 9L)));
        service.recordDeadLetter();

        ReservationsResponse response = service.reservations();

        assertThat(response.ordersReserved()).isEqualTo(7);
        assertThat(response.deadLettered()).isEqualTo(1);
        assertThat(response.unitsBySku()).containsEntry("SKU-1", 9L);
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
