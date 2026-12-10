package dev.kafkademo.order.service;

import dev.kafkademo.events.Topics;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.order.exception.EventPublishException;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

/** Publishes OrderPlaced to {@value Topics#ORDERS_PLACED}, keyed by customerId. */
@Component
public class OrderEventPublisher {

    private static final Duration ACK_TIMEOUT = Duration.ofSeconds(10);

    private final KafkaTemplate<String, OrderPlaced> kafkaTemplate;

    public OrderEventPublisher(KafkaTemplate<String, OrderPlaced> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /** Sends and waits for the broker acknowledgement. */
    public PublishedEvent publish(OrderPlaced event) {
        return awaitAck(publishAsync(event), event.getEventId());
    }

    /** Sends without waiting; call {@link #awaitAck} on the result. */
    public CompletableFuture<SendResult<String, OrderPlaced>> publishAsync(OrderPlaced event) {
        return kafkaTemplate.send(Topics.ORDERS_PLACED, event.getCustomerId(), event);
    }

    public PublishedEvent awaitAck(
            CompletableFuture<SendResult<String, OrderPlaced>> pending, String eventId) {
        try {
            SendResult<String, OrderPlaced> result =
                    pending.get(ACK_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            return new PublishedEvent(
                    result.getRecordMetadata().topic(),
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
        } catch (ExecutionException | TimeoutException e) {
            throw new EventPublishException("Event " + eventId + " was not acknowledged", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new EventPublishException("Interrupted while publishing " + eventId, e);
        }
    }
}
