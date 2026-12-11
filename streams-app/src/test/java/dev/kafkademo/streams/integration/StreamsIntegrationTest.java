package dev.kafkademo.streams.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.kafkademo.events.AvroTrustedPackages;
import dev.kafkademo.events.Topics;
import dev.kafkademo.events.avro.Customer;
import dev.kafkademo.events.avro.CustomerTier;
import dev.kafkademo.events.avro.EnrichedOrder;
import dev.kafkademo.events.avro.OrderItem;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.events.avro.PaymentProcessed;
import dev.kafkademo.events.avro.PaymentStatus;
import dev.kafkademo.streams.dto.CountryStatsResponse;
import dev.kafkademo.streams.service.StreamsQueryService;
import dev.kafkademo.testsupport.KafkaTestInfrastructure;
import io.apicurio.registry.serde.avro.AvroKafkaDeserializer;
import io.apicurio.registry.serde.avro.AvroKafkaSerializer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * The real app against a real broker and registry, exactly-once included: customer, order and
 * payment go in, an enriched order and a queryable country total come out.
 */
@SpringBootTest(properties = "STREAMS_STATE_DIR=target/kafka-streams-test")
class StreamsIntegrationTest {

    @Autowired private StreamsQueryService queryService;

    @DynamicPropertySource
    static void kafka(DynamicPropertyRegistry registry) {
        KafkaTestInfrastructure.registerProperties(registry);
        registry.add("STREAMS_APPLICATION_ID", () -> "order-enrichment-" + UUID.randomUUID());
    }

    @BeforeAll
    static void createTopics() {
        AvroTrustedPackages.register();
        for (String topic :
                List.of(
                        Topics.ORDERS_PLACED,
                        Topics.PAYMENTS_PROCESSED,
                        Topics.CUSTOMERS,
                        Topics.ORDERS_ENRICHED,
                        Topics.ORDER_STATS)) {
            KafkaTestInfrastructure.createTopic(topic, 6);
        }
    }

    @Test
    void enrichesAnOrderAndCountsItPerCountry() throws Exception {
        Instant now = Instant.now();
        send(
                Topics.CUSTOMERS,
                "cust-it",
                Customer.newBuilder()
                        .setCustomerId("cust-it")
                        .setName("Ines")
                        .setCountry("PT")
                        .setTier(CustomerTier.STANDARD)
                        .build());
        Thread.sleep(1_000);
        // Same key, so same partition, read before the real order: a poison pill like the one
        // scenario 5 sends must be skipped, not stop the application.
        sendRaw(Topics.ORDERS_PLACED, "cust-it", "not avro".getBytes(StandardCharsets.UTF_8));
        send(
                Topics.ORDERS_PLACED,
                "cust-it",
                OrderPlaced.newBuilder()
                        .setEventId("evt-it")
                        .setOccurredAt(now)
                        .setOrderId("ord-it")
                        .setCustomerId("cust-it")
                        .setItems(
                                List.of(
                                        OrderItem.newBuilder()
                                                .setSku("SKU-1")
                                                .setQuantity(2)
                                                .setUnitPriceCents(450)
                                                .build()))
                        .setTotalCents(900)
                        .build());
        send(
                Topics.PAYMENTS_PROCESSED,
                "cust-it",
                PaymentProcessed.newBuilder()
                        .setEventId("evt-pay-it")
                        .setOccurredAt(now)
                        .setPaymentId("pay-ord-it")
                        .setOrderId("ord-it")
                        .setCustomerId("cust-it")
                        .setAmountCents(900)
                        .setStatus(PaymentStatus.APPROVED)
                        .build());

        List<EnrichedOrder> enriched = new ArrayList<>();
        try (KafkaConsumer<String, EnrichedOrder> consumer = consumer()) {
            consumer.subscribe(List.of(Topics.ORDERS_ENRICHED));
            await().atMost(Duration.ofSeconds(90))
                    .untilAsserted(
                            () -> {
                                consumer.poll(Duration.ofMillis(500))
                                        .forEach(record -> enriched.add(record.value()));
                                assertThat(enriched).isNotEmpty();
                            });
        }
        EnrichedOrder order = enriched.getFirst();
        assertThat(order.getOrderId()).isEqualTo("ord-it");
        assertThat(order.getCountry()).isEqualTo("PT");
        assertThat(order.getPaymentStatus()).isEqualTo("APPROVED");

        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(
                        () -> {
                            CountryStatsResponse stats = queryService.recentCountryStats(10);
                            assertThat(stats.windows())
                                    .anySatisfy(
                                            window -> {
                                                assertThat(window.country()).isEqualTo("PT");
                                                assertThat(window.revenueCents()).isEqualTo(900);
                                            });
                        });
        assertThat(queryService.topology().state()).isEqualTo("RUNNING");
    }

    private static void sendRaw(String topic, String key, byte[] value) throws Exception {
        Map<String, Object> config =
                Map.of(
                        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                        KafkaTestInfrastructure.bootstrapServers(),
                        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                        StringSerializer.class,
                        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                        ByteArraySerializer.class);
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(config)) {
            producer.send(new ProducerRecord<>(topic, key, value)).get(10, TimeUnit.SECONDS);
        }
    }

    private static <T> void send(String topic, String key, T value) throws Exception {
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
        try (KafkaProducer<String, T> producer = new KafkaProducer<>(config)) {
            producer.send(new ProducerRecord<>(topic, key, value)).get(10, TimeUnit.SECONDS);
        }
    }

    private static KafkaConsumer<String, EnrichedOrder> consumer() {
        Map<String, Object> config = new HashMap<>();
        config.put(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                KafkaTestInfrastructure.bootstrapServers());
        config.put(ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID());
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // Exactly-once output is written in transactions: read only committed records.
        config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, AvroKafkaDeserializer.class);
        config.put("apicurio.registry.url", KafkaTestInfrastructure.registryUrl());
        config.put("apicurio.registry.use-specific-avro-reader", true);
        return new KafkaConsumer<>(config);
    }
}
