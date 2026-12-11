package dev.kafkademo.payment.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.kafkademo.events.AvroTrustedPackages;
import dev.kafkademo.events.Topics;
import dev.kafkademo.events.avro.OrderItem;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.events.avro.PaymentProcessed;
import dev.kafkademo.payment.service.PaymentDecider;
import dev.kafkademo.payment.service.PaymentService;
import dev.kafkademo.testsupport.KafkaTestInfrastructure;
import io.apicurio.registry.serde.avro.AvroKafkaDeserializer;
import io.apicurio.registry.serde.avro.AvroKafkaSerializer;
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
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/** An order goes in, a payment for it comes out, keyed by the same customer. */
@SpringBootTest(properties = "PAYMENT_DELAY=0ms")
class PaymentIntegrationTest {

    private static final int ORDERS = 20;

    @Autowired private PaymentService paymentService;
    @Autowired private PaymentDecider decider;

    @DynamicPropertySource
    static void kafka(DynamicPropertyRegistry registry) {
        KafkaTestInfrastructure.registerProperties(registry);
    }

    @BeforeAll
    static void createTopics() {
        AvroTrustedPackages.register();
        KafkaTestInfrastructure.createTopic(Topics.ORDERS_PLACED, 6);
        KafkaTestInfrastructure.createTopic(Topics.PAYMENTS_PROCESSED, 6);
    }

    @Test
    void everyOrderGetsOnePaymentWithTheSameKey() throws Exception {
        publishOrders();

        await().atMost(Duration.ofSeconds(60))
                .untilAsserted(
                        () -> {
                            var summary = paymentService.summary();
                            assertThat(summary.approved() + summary.declined()).isEqualTo(ORDERS);
                        });

        List<PaymentProcessed> payments = readPayments();
        assertThat(payments).hasSize(ORDERS);
        assertThat(payments)
                .allSatisfy(
                        payment -> {
                            assertThat(payment.getAmountCents()).isEqualTo(300);
                            assertThat(payment.getStatus())
                                    .isEqualTo(decider.decide(payment.getOrderId()));
                            assertThat(payment.getPaymentId())
                                    .isEqualTo("pay-" + payment.getOrderId());
                        });
    }

    private static void publishOrders() throws Exception {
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
            for (int i = 0; i < ORDERS; i++) {
                OrderPlaced order =
                        OrderPlaced.newBuilder()
                                .setEventId("evt-" + i)
                                .setOccurredAt(Instant.parse("2026-12-11T12:00:00Z"))
                                .setOrderId("ord-pay-" + i)
                                .setCustomerId("cust-" + (i % 4))
                                .setItems(
                                        List.of(
                                                OrderItem.newBuilder()
                                                        .setSku("SKU-1")
                                                        .setQuantity(3)
                                                        .setUnitPriceCents(100)
                                                        .build()))
                                .setTotalCents(300)
                                .build();
                producer.send(
                                new ProducerRecord<>(
                                        Topics.ORDERS_PLACED, order.getCustomerId(), order))
                        .get(10, TimeUnit.SECONDS);
            }
        }
    }

    private static List<PaymentProcessed> readPayments() {
        Map<String, Object> config = new HashMap<>();
        config.put(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                KafkaTestInfrastructure.bootstrapServers());
        config.put(ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID());
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, AvroKafkaDeserializer.class);
        config.put("apicurio.registry.url", KafkaTestInfrastructure.registryUrl());
        config.put("apicurio.registry.use-specific-avro-reader", true);
        List<PaymentProcessed> payments = new ArrayList<>();
        try (KafkaConsumer<String, PaymentProcessed> consumer = new KafkaConsumer<>(config)) {
            consumer.subscribe(List.of(Topics.PAYMENTS_PROCESSED));
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (payments.size() < ORDERS && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofSeconds(1))
                        .forEach(
                                record -> {
                                    assertThat(record.key())
                                            .isEqualTo(record.value().getCustomerId());
                                    payments.add(record.value());
                                });
            }
        }
        return payments;
    }
}
