package dev.kafkademo.inventory.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.kafkademo.events.AvroTrustedPackages;
import dev.kafkademo.events.Topics;
import dev.kafkademo.events.avro.OrderItem;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.inventory.dto.ReservationsResponse;
import dev.kafkademo.inventory.exception.InvalidOrderException;
import dev.kafkademo.inventory.failure.FailureMode;
import dev.kafkademo.inventory.failure.FailureSimulator;
import dev.kafkademo.inventory.failure.TransientProcessingException;
import dev.kafkademo.inventory.service.InventoryService;
import dev.kafkademo.kafka.ConsumptionStats;
import dev.kafkademo.testsupport.KafkaTestInfrastructure;
import dev.kafkademo.testsupport.PostgresTestInfrastructure;
import io.apicurio.registry.serde.avro.AvroKafkaSerializer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * At-least-once delivery made safe: duplicates are skipped, transient failures recover through
 * retry topics without blocking the partition, and poison events end up in the dead-letter topic
 * with the reason attached. Retry delays are shortened to 200 ms, 400 ms and 800 ms.
 */
@SpringBootTest(
        properties = {
            "CONSUMER_CONCURRENCY=2",
            "RETRY_INITIAL_DELAY_MS=200",
            "RETRY_MULTIPLIER=2",
            "RETRY_MAX_DELAY_MS=1000"
        })
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class InventoryReliabilityIntegrationTest {

    private static final Duration WAIT = Duration.ofSeconds(60);
    private static final int ORDERS = 30;

    @Autowired private InventoryService inventoryService;
    @Autowired private FailureSimulator failureSimulator;
    @Autowired private ConsumptionStats stats;

    @DynamicPropertySource
    static void infrastructure(DynamicPropertyRegistry registry) {
        KafkaTestInfrastructure.registerProperties(registry);
        PostgresTestInfrastructure.registerProperties(registry);
    }

    @BeforeAll
    static void createTopic() {
        AvroTrustedPackages.register();
        KafkaTestInfrastructure.createTopic(Topics.ORDERS_PLACED, 6);
    }

    @AfterEach
    void switchFailuresOff() {
        failureSimulator.setMode(FailureMode.OFF);
    }

    @Test
    @Order(1)
    void groupSharesAllPartitionsAndProcessesEachEventOnce() {
        List<OrderPlaced> orders = new ArrayList<>();
        for (int i = 0; i < ORDERS; i++) {
            orders.add(order("grp-" + i, "cust-" + (i % 10), 1));
        }
        publish(orders);

        awaitReserved(ORDERS);

        assertThat(stats.snapshot().groupId()).isEqualTo("inventory");
        assertThat(stats.snapshot().assignedPartitions())
                .hasSize(6)
                .allMatch(partition -> partition.startsWith(Topics.ORDERS_PLACED + "-"));
        assertThat(stats.snapshot().processedTotal()).isEqualTo(ORDERS);
    }

    @Test
    @Order(2)
    void sameEventDeliveredThreeTimesIsReservedOnce() {
        ReservationsResponse before = inventoryService.reservations();
        OrderPlaced order = order("dup-1", "cust-dup", 2);

        publish(List.of(order, order, order));

        await().atMost(WAIT)
                .untilAsserted(
                        () ->
                                assertThat(inventoryService.reservations().duplicatesSkipped())
                                        .isEqualTo(before.duplicatesSkipped() + 2));
        ReservationsResponse after = inventoryService.reservations();
        assertThat(after.ordersReserved()).isEqualTo(before.ordersReserved() + 1);
        assertThat(after.unitsBySku().get("SKU-1")).isEqualTo(before.unitsBySku().get("SKU-1") + 2);
    }

    @Test
    @Order(3)
    void transientFailureRecoversThroughTheRetryTopics() {
        ReservationsResponse before = inventoryService.reservations();
        failureSimulator.setMode(FailureMode.TRANSIENT);

        publish(List.of(order("transient-1", "cust-transient", 1)));

        awaitReserved(before.ordersReserved() + 1);
        assertThat(inventoryService.reservations().deadLettered()).isEqualTo(before.deadLettered());
        assertThat(retryTopicKeys()).contains("cust-transient");
    }

    @Test
    @Order(4)
    void invalidEventGoesStraightToTheDeadLetterTopic() {
        publish(List.of(order("invalid-1", "cust-invalid", 500)));

        ConsumerRecord<String, byte[]> dead = awaitDeadLetter("cust-invalid");

        assertThat(header(dead, KafkaHeaders.ORIGINAL_TOPIC)).isEqualTo(Topics.ORDERS_PLACED);
        assertThat(header(dead, KafkaHeaders.EXCEPTION_CAUSE_FQCN))
                .isEqualTo(InvalidOrderException.class.getName());
        assertThat(header(dead, KafkaHeaders.EXCEPTION_MESSAGE)).contains("500 units of SKU-1");
        assertThat(retryTopicKeys()).doesNotContain("cust-invalid");
    }

    @Test
    @Order(5)
    void eventThatKeepsFailingEndsInTheDeadLetterTopicAfterEveryRetry() {
        failureSimulator.setMode(FailureMode.ALWAYS_FAIL);

        publish(List.of(order("outage-1", "cust-outage", 1)));

        ConsumerRecord<String, byte[]> dead = awaitDeadLetter("cust-outage");
        assertThat(header(dead, KafkaHeaders.ORIGINAL_TOPIC)).isEqualTo(Topics.ORDERS_PLACED);
        assertThat(header(dead, KafkaHeaders.EXCEPTION_CAUSE_FQCN))
                .isEqualTo(TransientProcessingException.class.getName());
        assertThat(retryTopicKeys()).filteredOn("cust-outage"::equals).hasSize(3);
        await().atMost(WAIT)
                .untilAsserted(
                        () ->
                                assertThat(inventoryService.reservations().deadLettered())
                                        .isPositive());
    }

    @Test
    @Order(6)
    void malformedPayloadIsKeptByteForByteInTheDeadLetterTopic() {
        byte[] garbage = "this is not avro".getBytes(StandardCharsets.UTF_8);
        try (KafkaProducer<String, byte[]> producer =
                new KafkaProducer<>(
                        Map.of(
                                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                                KafkaTestInfrastructure.bootstrapServers()),
                        new StringSerializer(),
                        new ByteArraySerializer())) {
            producer.send(new ProducerRecord<>(Topics.ORDERS_PLACED, "cust-garbage", garbage));
            producer.flush();
        }

        ConsumerRecord<String, byte[]> dead = awaitDeadLetter("cust-garbage");

        assertThat(dead.value()).isEqualTo(garbage);
        assertThat(header(dead, KafkaHeaders.EXCEPTION_FQCN)).contains("DeserializationException");
    }

    private void awaitReserved(long expected) {
        await().atMost(WAIT)
                .untilAsserted(
                        () ->
                                assertThat(inventoryService.reservations().ordersReserved())
                                        .isEqualTo(expected));
    }

    private static ConsumerRecord<String, byte[]> awaitDeadLetter(String key) {
        List<ConsumerRecord<String, byte[]>> found = new ArrayList<>();
        await().atMost(WAIT)
                .untilAsserted(
                        () -> {
                            found.clear();
                            readAll(Topics.ORDERS_PLACED_DLT).stream()
                                    .filter(record -> key.equals(record.key()))
                                    .forEach(found::add);
                            assertThat(found).hasSize(1);
                        });
        return found.getFirst();
    }

    private static List<String> retryTopicKeys() {
        List<String> keys = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            readAll(Topics.ORDERS_PLACED + "-retry-" + i).forEach(record -> keys.add(record.key()));
        }
        return keys;
    }

    private static List<ConsumerRecord<String, byte[]>> readAll(String topic) {
        Map<String, Object> config =
                Map.of(
                        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                        KafkaTestInfrastructure.bootstrapServers(),
                        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,
                        false);
        try (KafkaConsumer<String, byte[]> consumer =
                new KafkaConsumer<>(
                        config, new StringDeserializer(), new ByteArrayDeserializer())) {
            List<TopicPartition> partitions =
                    consumer.partitionsFor(topic).stream()
                            .map(info -> new TopicPartition(topic, info.partition()))
                            .toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
            while (partitions.stream().anyMatch(tp -> consumer.position(tp) < end.get(tp))) {
                consumer.poll(Duration.ofMillis(500)).forEach(records::add);
            }
            return records;
        }
    }

    private static String header(ConsumerRecord<String, byte[]> record, String name) {
        return Optional.ofNullable(record.headers().lastHeader(name))
                .map(Header::value)
                .map(value -> new String(value, StandardCharsets.UTF_8))
                .orElse(null);
    }

    private static void publish(List<OrderPlaced> orders) {
        Map<String, Object> config =
                Map.of(
                        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                        KafkaTestInfrastructure.bootstrapServers(),
                        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                        StringSerializer.class,
                        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                        AvroKafkaSerializer.class,
                        "apicurio.registry.url",
                        KafkaTestInfrastructure.registryUrl(),
                        "apicurio.registry.auto-register",
                        true);
        try (KafkaProducer<String, OrderPlaced> producer = new KafkaProducer<>(config)) {
            for (OrderPlaced order : orders) {
                producer.send(
                        new ProducerRecord<>(Topics.ORDERS_PLACED, order.getCustomerId(), order));
            }
            producer.flush();
        }
    }

    private static OrderPlaced order(String orderId, String customerId, int quantity) {
        return OrderPlaced.newBuilder()
                .setEventId("evt-" + orderId)
                .setOccurredAt(Instant.parse("2026-12-10T12:00:00Z"))
                .setOrderId(orderId)
                .setCustomerId(customerId)
                .setItems(
                        List.of(
                                OrderItem.newBuilder()
                                        .setSku("SKU-1")
                                        .setQuantity(quantity)
                                        .setUnitPriceCents(100)
                                        .build()))
                .setTotalCents(100L * quantity)
                .build();
    }
}
