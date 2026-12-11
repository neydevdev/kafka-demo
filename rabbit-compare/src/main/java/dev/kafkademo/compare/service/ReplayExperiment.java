package dev.kafkademo.compare.service;

import dev.kafkademo.compare.broker.KafkaLab;
import dev.kafkademo.compare.broker.KeyedValue;
import dev.kafkademo.compare.broker.RabbitLab;
import dev.kafkademo.compare.config.CompareNames;
import dev.kafkademo.compare.config.CompareProperties;
import dev.kafkademo.compare.dto.ReplayComparison;
import dev.kafkademo.compare.dto.ReplayRequest;
import dev.kafkademo.compare.dto.ReplaySide;
import dev.kafkademo.compare.exception.ExperimentTimeoutException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.common.TopicPartition;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.stereotype.Service;

/** Publish N messages once, consume them, then try to consume the same messages again. */
@Service
public class ReplayExperiment {

    static final String STREAM_OFFSET_ARGUMENT = "x-stream-offset";

    static final String TAKEAWAY =
            "Reading a Kafka topic does not remove anything: any reader can go back to an offset or"
                    + " a timestamp and read again until retention deletes the segment. A RabbitMQ"
                    + " classic queue deletes a message once it is acknowledged, so the second pass"
                    + " finds nothing. RabbitMQ Streams close that gap with an append-only log you can"
                    + " read from an offset or timestamp, but without consumer groups, Kafka Streams"
                    + " or Connect around it.";

    private final KafkaLab kafka;
    private final RabbitLab rabbit;
    private final CompareProperties properties;

    public ReplayExperiment(KafkaLab kafka, RabbitLab rabbit, CompareProperties properties) {
        this.kafka = kafka;
        this.rabbit = rabbit;
        this.properties = properties;
    }

    public ReplayComparison run(ReplayRequest request) {
        List<KeyedValue> messages = new ArrayList<>(request.messages());
        for (int i = 0; i < request.messages(); i++) {
            messages.add(new KeyedValue("order-" + i, "OrderPlaced " + i));
        }
        return new ReplayComparison(
                runKafka(messages), runClassic(messages), runStream(messages), TAKEAWAY);
    }

    private ReplaySide runKafka(List<KeyedValue> messages) {
        Map<TopicPartition, Long> before = kafka.endOffsets(CompareNames.KAFKA_REPLAY_TOPIC);
        kafka.send(CompareNames.KAFKA_REPLAY_TOPIC, messages);
        Map<TopicPartition, Long> after = kafka.endOffsets(CompareNames.KAFKA_REPLAY_TOPIC);
        int first = kafka.read(before, after).size();
        int second = kafka.read(before, after).size();
        return new ReplaySide(
                "topic " + CompareNames.KAFKA_REPLAY_TOPIC + ", second reader seeks back",
                messages.size(),
                first,
                second);
    }

    private ReplaySide runClassic(List<KeyedValue> messages) {
        String queue = CompareNames.REPLAY_CLASSIC_QUEUE;
        rabbit.admin().purgeQueue(queue, false);
        rabbit.publish("", queue, messages, UUID.randomUUID().toString());
        int first = rabbit.drain(queue, messages.size()).size();
        int second = rabbit.drainQuietly(queue);
        return new ReplaySide(
                "classic queue " + queue + ", acknowledged on receipt",
                messages.size(),
                first,
                second);
    }

    /**
     * A stream keeps every run's messages, so each read starts at a timestamp taken just before
     * publishing and counts only this run's messages. Stream timestamps are per chunk and in whole
     * seconds, hence the one-second margin and the run id filter.
     */
    private ReplaySide runStream(List<KeyedValue> messages) {
        String queue = CompareNames.REPLAY_STREAM_QUEUE;
        String runId = UUID.randomUUID().toString();
        Date from = Date.from(Instant.now().minusSeconds(1));
        rabbit.publish("", queue, messages, runId);
        int first = readStream(queue, from, runId, messages.size());
        int second = readStream(queue, from, runId, messages.size());
        return new ReplaySide(
                "stream queue " + queue + ", each reader starts at a timestamp",
                messages.size(),
                first,
                second);
    }

    private int readStream(String queue, Date from, String runId, int expected) {
        AtomicInteger matched = new AtomicInteger();
        CountDownLatch done = new CountDownLatch(expected);
        SimpleMessageListenerContainer container =
                rabbit.listen(
                        queue,
                        1,
                        500,
                        Map.of(STREAM_OFFSET_ARGUMENT, from),
                        (Message message) -> {
                            if (runId.equals(RabbitLab.runId(message))) {
                                matched.incrementAndGet();
                                done.countDown();
                            }
                        });
        try {
            if (!done.await(properties.receiveTimeout().toMillis(), TimeUnit.MILLISECONDS)) {
                throw new ExperimentTimeoutException(
                        "RabbitMQ stream " + queue,
                        matched.get(),
                        expected,
                        properties.receiveTimeout());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while reading " + queue, e);
        } finally {
            container.stop();
        }
        return matched.get();
    }
}
