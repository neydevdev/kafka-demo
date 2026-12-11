package dev.kafkademo.compare.service;

import dev.kafkademo.compare.broker.KafkaLab;
import dev.kafkademo.compare.broker.KeyedValue;
import dev.kafkademo.compare.broker.RabbitLab;
import dev.kafkademo.compare.config.CompareNames;
import dev.kafkademo.compare.dto.PubSubComparison;
import dev.kafkademo.compare.dto.PubSubRequest;
import dev.kafkademo.compare.dto.PubSubSide;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.common.TopicPartition;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.FanoutExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.stereotype.Service;

/**
 * Publish N messages once and let S subscribers read them. Then add one more subscriber after the
 * fact and see what it can still get.
 */
@Service
public class PubSubExperiment {

    static final String TAKEAWAY =
            "Both brokers fan out: every subscriber got every message. The difference is the late"
                    + " subscriber. A Kafka topic keeps the messages, so a reader that joins later"
                    + " picks its starting offset and reads the history. A RabbitMQ fanout exchange"
                    + " copies each message into the queues bound at publish time, so a queue bound"
                    + " later starts empty.";

    private final KafkaLab kafka;
    private final RabbitLab rabbit;

    public PubSubExperiment(KafkaLab kafka, RabbitLab rabbit) {
        this.kafka = kafka;
        this.rabbit = rabbit;
    }

    public PubSubComparison run(PubSubRequest request) {
        List<KeyedValue> messages = messages(request.messages());
        return new PubSubComparison(
                runKafka(messages, request.subscribers()),
                runRabbit(messages, request.subscribers()),
                TAKEAWAY);
    }

    private PubSubSide runKafka(List<KeyedValue> messages, int subscribers) {
        long start = System.nanoTime();
        Map<TopicPartition, Long> before = kafka.endOffsets(CompareNames.KAFKA_PUBSUB_TOPIC);
        kafka.send(CompareNames.KAFKA_PUBSUB_TOPIC, messages);
        Map<TopicPartition, Long> after = kafka.endOffsets(CompareNames.KAFKA_PUBSUB_TOPIC);
        List<Integer> received = new ArrayList<>();
        for (int i = 0; i < subscribers; i++) {
            received.add(kafka.read(before, after).size());
        }
        int late = kafka.read(before, after).size();
        return new PubSubSide(
                "topic " + CompareNames.KAFKA_PUBSUB_TOPIC + ", one reader per subscriber",
                messages.size(),
                received,
                late,
                elapsedMs(start));
    }

    private PubSubSide runRabbit(List<KeyedValue> messages, int subscribers) {
        long start = System.nanoTime();
        for (int i = 1; i <= CompareNames.MAX_SUBSCRIBERS; i++) {
            rabbit.admin().purgeQueue(CompareNames.pubsubQueue(i), false);
        }
        rabbit.publish(CompareNames.PUBSUB_EXCHANGE, "", messages, UUID.randomUUID().toString());
        List<Integer> received = new ArrayList<>();
        for (int i = 1; i <= subscribers; i++) {
            received.add(rabbit.drain(CompareNames.pubsubQueue(i), messages.size()).size());
        }
        // Not exclusive: the template may read on a different connection than the admin declared
        // on.
        Queue lateQueue =
                new Queue(
                        CompareNames.PUBSUB_QUEUE_PREFIX + "late-" + UUID.randomUUID(),
                        false,
                        false,
                        false);
        Binding binding =
                BindingBuilder.bind(lateQueue)
                        .to(new FanoutExchange(CompareNames.PUBSUB_EXCHANGE, true, false));
        rabbit.admin().declareQueue(lateQueue);
        rabbit.admin().declareBinding(binding);
        int late;
        try {
            late = rabbit.drainQuietly(lateQueue.getName());
        } finally {
            rabbit.admin().deleteQueue(lateQueue.getName());
        }
        return new PubSubSide(
                "fanout exchange " + CompareNames.PUBSUB_EXCHANGE + ", one queue per subscriber",
                messages.size(),
                received,
                late,
                elapsedMs(start));
    }

    private static List<KeyedValue> messages(int count) {
        List<KeyedValue> messages = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            messages.add(new KeyedValue("order-" + i, "OrderPlaced " + i));
        }
        return messages;
    }

    static long elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }
}
