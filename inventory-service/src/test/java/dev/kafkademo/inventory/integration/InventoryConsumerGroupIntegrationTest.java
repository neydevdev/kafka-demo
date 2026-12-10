package dev.kafkademo.inventory.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.kafkademo.events.AvroTrustedPackages;
import dev.kafkademo.events.Topics;
import dev.kafkademo.events.avro.OrderItem;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.inventory.service.InventoryService;
import dev.kafkademo.kafka.ConsumptionSnapshot;
import dev.kafkademo.kafka.ConsumptionStats;
import dev.kafkademo.testsupport.KafkaTestInfrastructure;
import io.apicurio.registry.serde.avro.AvroKafkaSerializer;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * Two listener threads form one consumer group: together they own all 6 partitions and every event
 * is processed exactly once by the group.
 */
@SpringBootTest(properties = "CONSUMER_CONCURRENCY=2")
class InventoryConsumerGroupIntegrationTest {

    private static final int ORDERS = 30;

    @Autowired private ConsumptionStats stats;
    @Autowired private InventoryService inventoryService;

    @DynamicPropertySource
    static void kafka(DynamicPropertyRegistry registry) {
        KafkaTestInfrastructure.registerProperties(registry);
    }

    @BeforeAll
    static void createTopic() {
        AvroTrustedPackages.register();
        KafkaTestInfrastructure.createTopic(Topics.ORDERS_PLACED, 6);
    }

    @Test
    void groupSharesAllPartitionsAndProcessesEachEventOnce() {
        publishOrders();

        await().atMost(Duration.ofSeconds(60))
                .untilAsserted(
                        () ->
                                assertThat(inventoryService.reservations().ordersReserved())
                                        .isEqualTo(ORDERS));

        ConsumptionSnapshot snapshot = stats.snapshot();
        assertThat(snapshot.groupId()).isEqualTo("inventory");
        assertThat(snapshot.assignedPartitions()).hasSize(6);
        assertThat(snapshot.processedTotal()).isEqualTo(ORDERS);
        assertThat(inventoryService.reservations().unitsBySku().get("SKU-1"))
                .isEqualTo((long) ORDERS);
    }

    private static void publishOrders() {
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
                OrderPlaced order = order(i);
                producer.send(
                        new ProducerRecord<>(Topics.ORDERS_PLACED, order.getCustomerId(), order));
            }
            producer.flush();
        }
    }

    private static OrderPlaced order(int index) {
        return OrderPlaced.newBuilder()
                .setEventId("evt-" + index)
                .setOccurredAt(Instant.parse("2026-12-10T12:00:00Z"))
                .setOrderId("ord-" + index)
                .setCustomerId("cust-" + (index % 10))
                .setItems(
                        List.of(
                                OrderItem.newBuilder()
                                        .setSku("SKU-1")
                                        .setQuantity(1)
                                        .setUnitPriceCents(100)
                                        .build()))
                .setTotalCents(100)
                .build();
    }
}
