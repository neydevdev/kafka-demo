package dev.kafkademo.order.service;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import dev.kafkademo.events.avro.OrderItem;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.order.exception.EventPublishException;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

class OrderEventPublisherTest {

    @Test
    @SuppressWarnings("unchecked")
    void brokerFailureBecomesEventPublishException() {
        KafkaTemplate<String, OrderPlaced> template = mock(KafkaTemplate.class);
        when(template.send(anyString(), anyString(), any(OrderPlaced.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("down")));
        OrderEventPublisher publisher = new OrderEventPublisher(template);

        assertThatThrownBy(() -> publisher.publish(sampleEvent()))
                .isInstanceOf(EventPublishException.class)
                .hasMessageContaining("evt-1");
    }

    @Test
    void interruptedWaitBecomesEventPublishException() {
        OrderEventPublisher publisher = new OrderEventPublisher(null);
        Thread.currentThread().interrupt();

        assertThatThrownBy(() -> publisher.awaitAck(new CompletableFuture<>(), "evt-2"))
                .isInstanceOf(EventPublishException.class)
                .hasMessageContaining("Interrupted");
        Thread.interrupted();
    }

    private static OrderPlaced sampleEvent() {
        return OrderPlaced.newBuilder()
                .setEventId("evt-1")
                .setOccurredAt(Instant.parse("2026-12-10T12:00:00Z"))
                .setOrderId("ord-1")
                .setCustomerId("cust-1")
                .setItems(
                        List.of(
                                OrderItem.newBuilder()
                                        .setSku("SKU-1")
                                        .setQuantity(1)
                                        .setUnitPriceCents(100)
                                        .build()))
                .setTotalCents(100)
                .build();
    }
}
