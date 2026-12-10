package dev.kafkademo.order.service;

import dev.kafkademo.events.Topics;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.order.exception.EventPublishException;
import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

/**
 * Writes bytes that are not Avro to {@value Topics#ORDERS_PLACED}, the way a buggy or foreign
 * producer might. Consumers cannot deserialize them: a "poison pill". It uses its own producer with
 * the same connection settings, so the normal Avro producer stays untouched.
 */
@Component
public class MalformedEventPublisher {

    static final byte[] PAYLOAD =
            "{\"orderId\": \"not-avro\", \"note\": \"plain JSON where Avro was expected\"}"
                    .getBytes(StandardCharsets.UTF_8);

    private static final Duration ACK_TIMEOUT = Duration.ofSeconds(10);

    private final DefaultKafkaProducerFactory<String, byte[]> producerFactory;
    private final KafkaTemplate<String, byte[]> template;

    public MalformedEventPublisher(ProducerFactory<String, OrderPlaced> avroProducerFactory) {
        this.producerFactory =
                new DefaultKafkaProducerFactory<>(
                        avroProducerFactory.getConfigurationProperties(),
                        new StringSerializer(),
                        new ByteArraySerializer());
        this.template = new KafkaTemplate<>(producerFactory);
    }

    public PublishedEvent publish(String key) {
        try {
            SendResult<String, byte[]> result =
                    template.send(Topics.ORDERS_PLACED, key, PAYLOAD)
                            .get(ACK_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            return new PublishedEvent(
                    result.getRecordMetadata().topic(),
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
        } catch (ExecutionException | TimeoutException e) {
            throw new EventPublishException(
                    "Malformed record for " + key + " was not acknowledged", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new EventPublishException("Interrupted while publishing for " + key, e);
        }
    }

    @PreDestroy
    void close() {
        producerFactory.destroy();
    }
}
