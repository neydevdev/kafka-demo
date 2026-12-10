package dev.kafkademo.notification.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.notification.controller.NotificationController;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class NotificationServiceTest {

    @Test
    void countsSentConfirmations() {
        NotificationService service = new NotificationService(Duration.ZERO);

        service.sendOrderConfirmation(order());
        service.sendOrderConfirmation(order());

        assertThat(new NotificationController(service).stats().sent()).isEqualTo(2);
    }

    @Test
    void reportsConfiguredDelay() {
        NotificationService service = new NotificationService(Duration.ofMillis(250));

        assertThat(service.stats().delayMillis()).isEqualTo(250);
    }

    @Test
    void interruptionIsReportedAndFlagRestored() {
        NotificationService service = new NotificationService(Duration.ofSeconds(5));
        Thread.currentThread().interrupt();

        assertThatThrownBy(() -> service.sendOrderConfirmation(order()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("ord-1");
        assertThat(Thread.interrupted()).isTrue();
    }

    private static OrderPlaced order() {
        return OrderPlaced.newBuilder()
                .setEventId("evt-1")
                .setOccurredAt(Instant.parse("2026-12-10T12:00:00Z"))
                .setOrderId("ord-1")
                .setCustomerId("cust-1")
                .setItems(List.of())
                .setTotalCents(0)
                .build();
    }
}
