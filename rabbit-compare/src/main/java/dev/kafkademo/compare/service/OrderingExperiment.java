package dev.kafkademo.compare.service;

import dev.kafkademo.compare.broker.KafkaLab;
import dev.kafkademo.compare.broker.KeyedValue;
import dev.kafkademo.compare.broker.RabbitLab;
import dev.kafkademo.compare.config.CompareNames;
import dev.kafkademo.compare.config.CompareProperties;
import dev.kafkademo.compare.dto.OrderingComparison;
import dev.kafkademo.compare.dto.OrderingRequest;
import dev.kafkademo.compare.dto.OrderingSide;
import dev.kafkademo.compare.exception.ExperimentTimeoutException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.apache.kafka.common.TopicPartition;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.stereotype.Service;

/**
 * K keys, M messages per key, numbered 0..M-1, consumed by C consumers that each spend a random
 * moment on every message. The question is whether each key's messages are still processed in the
 * order they were published.
 */
@Service
public class OrderingExperiment {

    static final String TAKEAWAY =
            "Kafka keeps per-key order with parallel consumers: a key always maps to one partition"
                    + " and a partition has one consumer in the group. Parallelism is capped by the"
                    + " partition count, so consumers beyond it sit idle. RabbitMQ competing"
                    + " consumers share one queue with no cap, but messages of the same key run on"
                    + " different consumers at the same time and finish out of order. A single"
                    + " active consumer queue restores order by letting only one consumer work.";

    private final KafkaLab kafka;
    private final RabbitLab rabbit;
    private final CompareProperties properties;

    public OrderingExperiment(KafkaLab kafka, RabbitLab rabbit, CompareProperties properties) {
        this.kafka = kafka;
        this.rabbit = rabbit;
        this.properties = properties;
    }

    public OrderingComparison run(OrderingRequest request) {
        List<KeyedValue> messages = messages(request.keys(), request.messagesPerKey());
        return new OrderingComparison(
                runKafka(messages, request.consumers()),
                runRabbit(CompareNames.WORK_QUEUE, "competing consumers", messages, request),
                runRabbit(
                        CompareNames.SINGLE_ACTIVE_QUEUE,
                        "single active consumer",
                        messages,
                        request),
                TAKEAWAY);
    }

    private OrderingSide runKafka(List<KeyedValue> messages, int consumers) {
        Map<TopicPartition, Long> before = kafka.endOffsets(CompareNames.KAFKA_ORDERING_TOPIC);
        kafka.send(CompareNames.KAFKA_ORDERING_TOPIC, messages);
        Map<TopicPartition, Long> after = kafka.endOffsets(CompareNames.KAFKA_ORDERING_TOPIC);

        List<Map<TopicPartition, Long>> assignments = assign(before, consumers);
        OrderTracker tracker = new OrderTracker();
        long start = System.nanoTime();
        try (ExecutorService pool = Executors.newFixedThreadPool(consumers)) {
            List<Future<?>> running = new ArrayList<>();
            for (int i = 0; i < consumers; i++) {
                Map<TopicPartition, Long> from = assignments.get(i);
                String consumer = "kafka-consumer-" + i;
                running.add(
                        pool.submit(
                                () ->
                                        kafka.consume(
                                                from,
                                                after,
                                                record -> {
                                                    simulateWork();
                                                    tracker.processed(
                                                            record.key(),
                                                            Integer.parseInt(record.value()),
                                                            consumer);
                                                })));
            }
            for (Future<?> result : running) {
                result.get();
            }
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new IllegalStateException("Kafka consumer failed", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while consuming", e);
        }
        return new OrderingSide(
                "topic "
                        + CompareNames.KAFKA_ORDERING_TOPIC
                        + " ("
                        + before.size()
                        + " partitions), one consumer per partition",
                messages.size(),
                consumers,
                tracker.activeConsumers(),
                tracker.outOfOrder(),
                tracker.keysAffected(),
                PubSubExperiment.elapsedMs(start));
    }

    /**
     * Spreads the partitions over the consumers the way a group does: each partition goes to
     * exactly one consumer. With more consumers than partitions, the extra consumers get nothing.
     */
    static List<Map<TopicPartition, Long>> assign(
            Map<TopicPartition, Long> partitions, int consumers) {
        List<Map<TopicPartition, Long>> assignments = new ArrayList<>();
        for (int i = 0; i < consumers; i++) {
            assignments.add(new HashMap<>());
        }
        partitions.forEach(
                (partition, offset) ->
                        assignments.get(partition.partition() % consumers).put(partition, offset));
        return assignments;
    }

    private OrderingSide runRabbit(
            String queue, String model, List<KeyedValue> messages, OrderingRequest request) {
        rabbit.admin().purgeQueue(queue, false);
        rabbit.publish("", queue, messages, UUID.randomUUID().toString());

        OrderTracker tracker = new OrderTracker();
        CountDownLatch done = new CountDownLatch(messages.size());
        long start = System.nanoTime();
        SimpleMessageListenerContainer container =
                rabbit.listen(
                        queue,
                        request.consumers(),
                        1,
                        Map.of(),
                        (Message message) -> {
                            simulateWork();
                            tracker.processed(
                                    RabbitLab.key(message),
                                    Integer.parseInt(RabbitLab.body(message)),
                                    Thread.currentThread().getName());
                            done.countDown();
                        });
        try {
            if (!done.await(properties.receiveTimeout().toMillis(), TimeUnit.MILLISECONDS)) {
                throw new ExperimentTimeoutException(
                        "RabbitMQ queue " + queue,
                        tracker.processed(),
                        messages.size(),
                        properties.receiveTimeout());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while consuming " + queue, e);
        } finally {
            container.stop();
        }
        return new OrderingSide(
                model + " on queue " + queue,
                messages.size(),
                request.consumers(),
                tracker.activeConsumers(),
                tracker.outOfOrder(),
                tracker.keysAffected(),
                PubSubExperiment.elapsedMs(start));
    }

    private void simulateWork() {
        long maxNanos = properties.maxProcessingJitter().toNanos();
        if (maxNanos > 0) {
            LockSupport.parkNanos(ThreadLocalRandom.current().nextLong(maxNanos));
        }
    }

    /**
     * Key by key: each customer sends a burst of events in a row, the case where ordering matters
     * and where competing consumers pick up neighbouring events of one customer at the same time.
     */
    static List<KeyedValue> messages(int keys, int messagesPerKey) {
        List<KeyedValue> messages = new ArrayList<>(keys * messagesPerKey);
        for (int key = 0; key < keys; key++) {
            for (int sequence = 0; sequence < messagesPerKey; sequence++) {
                messages.add(new KeyedValue("customer-" + key, Integer.toString(sequence)));
            }
        }
        return messages;
    }
}
