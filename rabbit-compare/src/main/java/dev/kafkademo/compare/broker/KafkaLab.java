package dev.kafkademo.compare.broker;

import dev.kafkademo.compare.config.CompareProperties;
import dev.kafkademo.compare.exception.ExperimentTimeoutException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.stereotype.Component;

/**
 * Plain Kafka clients for the experiments. Each run notes the end offsets before it publishes and
 * after, then reads exactly that range, so earlier runs on the same topic never leak into a result.
 * Readers use assign() and seek() with no group: each reader keeps its own position, which is what
 * an independent consumer group gives you, without waiting for a group to form.
 */
@Component
public class KafkaLab {

    private final String bootstrapServers;
    private final CompareProperties properties;

    public KafkaLab(KafkaProperties kafkaProperties, CompareProperties properties) {
        this.bootstrapServers = String.join(",", kafkaProperties.getBootstrapServers());
        this.properties = properties;
    }

    /** Current end offset of every partition of the topic. */
    public Map<TopicPartition, Long> endOffsets(String topic) {
        try (KafkaConsumer<String, String> consumer = newConsumer()) {
            List<TopicPartition> partitions = new ArrayList<>();
            for (PartitionInfo info : consumer.partitionsFor(topic)) {
                partitions.add(new TopicPartition(topic, info.partition()));
            }
            return new HashMap<>(consumer.endOffsets(partitions));
        }
    }

    /**
     * Publishes every message with acks=all and waits until the brokers have stored all of them.
     */
    public void send(String topic, List<KeyedValue> messages) {
        Map<String, Object> config =
                Map.of(
                        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                        bootstrapServers,
                        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                        StringSerializer.class,
                        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                        StringSerializer.class,
                        ProducerConfig.ACKS_CONFIG,
                        "all",
                        ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,
                        true);
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(config)) {
            List<Future<RecordMetadata>> results = new ArrayList<>(messages.size());
            for (KeyedValue message : messages) {
                results.add(
                        producer.send(new ProducerRecord<>(topic, message.key(), message.value())));
            }
            for (Future<RecordMetadata> result : results) {
                result.get();
            }
        } catch (ExecutionException e) {
            throw new IllegalStateException("Kafka rejected a message on " + topic, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while publishing to " + topic, e);
        }
    }

    /** Reads every record between the two offset snapshots with one reader. */
    public List<ConsumerRecord<String, String>> read(
            Map<TopicPartition, Long> from, Map<TopicPartition, Long> to) {
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        consume(from, to, records::add);
        return records;
    }

    /**
     * Hands every record between the two snapshots to the handler, in partition order, on the
     * calling thread. Only the partitions present in {@code from} are read.
     */
    public void consume(
            Map<TopicPartition, Long> from,
            Map<TopicPartition, Long> to,
            Consumer<ConsumerRecord<String, String>> handler) {
        int expected = 0;
        for (Map.Entry<TopicPartition, Long> start : from.entrySet()) {
            expected += (int) (to.get(start.getKey()) - start.getValue());
        }
        if (expected == 0) {
            return;
        }
        int received = 0;
        long deadline = System.nanoTime() + properties.receiveTimeout().toNanos();
        try (KafkaConsumer<String, String> consumer = newConsumer()) {
            consumer.assign(from.keySet());
            from.forEach(consumer::seek);
            while (received < expected) {
                if (System.nanoTime() > deadline) {
                    throw new ExperimentTimeoutException(
                            "Kafka reader", received, expected, properties.receiveTimeout());
                }
                for (ConsumerRecord<String, String> record :
                        consumer.poll(Duration.ofMillis(200))) {
                    TopicPartition partition =
                            new TopicPartition(record.topic(), record.partition());
                    if (record.offset() < to.get(partition)) {
                        handler.accept(record);
                        received++;
                    }
                }
            }
        }
    }

    private KafkaConsumer<String, String> newConsumer() {
        Map<String, Object> config =
                Map.of(
                        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                        bootstrapServers,
                        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                        StringDeserializer.class,
                        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                        StringDeserializer.class,
                        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,
                        false);
        return new KafkaConsumer<>(config);
    }
}
