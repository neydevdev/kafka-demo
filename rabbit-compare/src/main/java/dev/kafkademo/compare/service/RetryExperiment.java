package dev.kafkademo.compare.service;

import dev.kafkademo.compare.broker.KeyedValue;
import dev.kafkademo.compare.broker.RabbitLab;
import dev.kafkademo.compare.config.CompareNames;
import dev.kafkademo.compare.config.CompareProperties;
import dev.kafkademo.compare.dto.RetryComparison;
import dev.kafkademo.compare.dto.RetryRequest;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.stereotype.Service;

/**
 * One message that always fails. The listener rejects it, the main queue dead-letters it to the
 * wait queue, the wait queue's TTL sends it back, until the listener gives up and parks it.
 */
@Service
public class RetryExperiment {

    static final String KAFKA_EQUIVALENT =
            "make scenario-5: inventory-service retries on orders.placed.v1-retry-0/1/2 (1 s, 10 s,"
                    + " 60 s) and then writes to orders.placed.v1-dlt, which dlq-admin can list and"
                    + " replay.";

    static final String TAKEAWAY =
            "Both brokers can retry later without blocking the messages behind the failing one. In"
                    + " RabbitMQ you build it from a dead-letter exchange and a TTL queue, and the"
                    + " attempt count comes from the x-death header. In Kafka, Spring's"
                    + " @RetryableTopic builds retry and dead-letter topics for you. The parked"
                    + " RabbitMQ message lives only in the parking queue, and is gone once read"
                    + " from there; the Kafka original stays in the main topic and the dead letter"
                    + " stays in the DLT, both replayable from their offsets.";

    private static final String REJECTED = "rejected";

    private final RabbitLab rabbit;
    private final CompareProperties properties;

    public RetryExperiment(RabbitLab rabbit, CompareProperties properties) {
        this.rabbit = rabbit;
        this.properties = properties;
    }

    public RetryComparison run(RetryRequest request) {
        rabbit.admin().purgeQueue(CompareNames.RETRY_MAIN_QUEUE, false);
        rabbit.admin().purgeQueue(CompareNames.RETRY_WAIT_QUEUE, false);
        rabbit.admin().purgeQueue(CompareNames.RETRY_PARKING_QUEUE, false);

        String runId = UUID.randomUUID().toString();
        List<Long> attemptsAtMs = Collections.synchronizedList(new ArrayList<>());
        long start = System.nanoTime();
        SimpleMessageListenerContainer container =
                rabbit.listen(
                        CompareNames.RETRY_MAIN_QUEUE,
                        1,
                        1,
                        Map.of(),
                        (Message message) -> {
                            boolean ours = runId.equals(RabbitLab.runId(message));
                            int attempt = attempt(message);
                            if (ours) {
                                attemptsAtMs.add(PubSubExperiment.elapsedMs(start));
                            }
                            if (ours && attempt < request.maxAttempts()) {
                                throw new AmqpRejectAndDontRequeueException(
                                        "Simulated failure, attempt " + attempt);
                            }
                            rabbit.send(
                                    CompareNames.RETRY_EXCHANGE,
                                    CompareNames.RETRY_PARKING_KEY,
                                    message);
                        });
        try {
            rabbit.publish(
                    CompareNames.RETRY_EXCHANGE,
                    CompareNames.RETRY_MAIN_KEY,
                    List.of(new KeyedValue("order-retry", "always fails")),
                    runId);
            Message parked = rabbit.drain(CompareNames.RETRY_PARKING_QUEUE, 1).getFirst();
            return new RetryComparison(
                    request.maxAttempts(),
                    properties.retryDelay().toMillis(),
                    List.copyOf(attemptsAtMs),
                    runId.equals(RabbitLab.runId(parked)),
                    PubSubExperiment.elapsedMs(start),
                    KAFKA_EQUIVALENT,
                    TAKEAWAY);
        } finally {
            container.stop();
        }
    }

    /** 1 for a first delivery, plus one for every time the main queue dead-lettered it. */
    static int attempt(Message message) {
        List<Map<String, ?>> deaths = message.getMessageProperties().getXDeathHeader();
        if (deaths == null) {
            return 1;
        }
        for (Map<String, ?> death : deaths) {
            if (CompareNames.RETRY_MAIN_QUEUE.equals(String.valueOf(death.get("queue")))
                    && REJECTED.equals(String.valueOf(death.get("reason")))
                    && death.get("count") instanceof Number count) {
                return count.intValue() + 1;
            }
        }
        return 1;
    }
}
