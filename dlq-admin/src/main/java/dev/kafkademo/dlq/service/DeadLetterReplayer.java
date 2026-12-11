package dev.kafkademo.dlq.service;

import dev.kafkademo.dlq.exception.ReplayFailedException;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Sends a dead letter back where it came from: same key (so the same partition and ordering as
 * other events for that key), same bytes, minus the failure and retry headers so the consumer
 * starts it afresh with a full set of retries.
 */
@Component
public class DeadLetterReplayer {

    private static final Duration ACK_TIMEOUT = Duration.ofSeconds(10);

    private final KafkaTemplate<String, byte[]> template;

    public DeadLetterReplayer(KafkaTemplate<String, byte[]> template) {
        this.template = template;
    }

    public RecordMetadata replay(ConsumerRecord<String, byte[]> deadLetter, String targetTopic) {
        ProducerRecord<String, byte[]> record =
                new ProducerRecord<>(targetTopic, deadLetter.key(), deadLetter.value());
        for (Header header : deadLetter.headers()) {
            if (isKept(header.key())) {
                record.headers().add(header);
            }
        }
        try {
            return template.send(record)
                    .get(ACK_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)
                    .getRecordMetadata();
        } catch (ExecutionException | TimeoutException e) {
            throw new ReplayFailedException(
                    "Replay to " + targetTopic + " was not acknowledged", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ReplayFailedException("Interrupted while replaying to " + targetTopic, e);
        }
    }

    /** Spring Kafka's failure headers start with kafka_, its retry bookkeeping with retry_topic. */
    static boolean isKept(String headerName) {
        return !headerName.startsWith("kafka_") && !headerName.startsWith("retry_topic");
    }
}
