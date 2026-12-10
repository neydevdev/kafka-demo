package dev.kafkademo.analytics.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.kafkademo.analytics.dto.ReplayFrom;
import dev.kafkademo.analytics.dto.ReplayRequest;
import dev.kafkademo.analytics.dto.ReplayResponse;
import dev.kafkademo.analytics.exception.InvalidReplayRequestException;
import dev.kafkademo.analytics.service.AnalyticsService;
import dev.kafkademo.analytics.service.ReplayService;
import dev.kafkademo.events.AvroTrustedPackages;
import dev.kafkademo.events.Topics;
import dev.kafkademo.events.avro.OrderItem;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.kafka.ConsumptionStats;
import dev.kafkademo.testsupport.KafkaTestInfrastructure;
import dev.kafkademo.testsupport.PostgresTestInfrastructure;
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
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/** Events stay in Kafka after they are consumed, so the read model can be rebuilt from them. */
@SpringBootTest
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class AnalyticsReplayIntegrationTest {

    private static final Duration WAIT = Duration.ofSeconds(60);

    @Autowired private AnalyticsService analyticsService;
    @Autowired private ReplayService replayService;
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

    @Test
    @Order(1)
    void replayFromBeginningRebuildsTheSameReadModel() {
        publish("a", 20);
        awaitOrders(20);
        long revenueBefore = analyticsService.summary().revenueCents();

        ReplayResponse response =
                replayService.replay(new ReplayRequest(ReplayFrom.BEGINNING, null));

        assertThat(response.rowsDeleted()).isEqualTo(20);
        assertThat(response.restartOffsets())
                .hasSize(6)
                .allSatisfy((p, o) -> assertThat(o).isZero());
        awaitOrders(20);
        assertThat(analyticsService.summary().revenueCents()).isEqualTo(revenueBefore);
        await().atMost(WAIT)
                .untilAsserted(() -> assertThat(stats.snapshot().processedTotal()).isEqualTo(40));
    }

    @Test
    @Order(2)
    void replayFromTimestampRebuildsOnlyLaterEvents() throws InterruptedException {
        Thread.sleep(50);
        Instant cutoff = Instant.now();
        Thread.sleep(50);
        publish("b", 5);
        awaitOrders(25);
        long processedBefore = stats.snapshot().processedTotal();

        ReplayResponse response =
                replayService.replay(new ReplayRequest(ReplayFrom.TIMESTAMP, cutoff));

        assertThat(response.rowsDeleted()).isEqualTo(5);
        awaitOrders(25);
        await().atMost(WAIT)
                .untilAsserted(
                        () ->
                                assertThat(stats.snapshot().processedTotal())
                                        .isEqualTo(processedBefore + 5));
    }

    @Test
    @Order(3)
    void timestampReplayNeedsATimestamp() {
        assertThatThrownBy(
                        () -> replayService.replay(new ReplayRequest(ReplayFrom.TIMESTAMP, null)))
                .isInstanceOf(InvalidReplayRequestException.class);
    }

    @Test
    @Order(4)
    void timestampAfterLastEventReplaysNothing() {
        ReplayResponse response =
                replayService.replay(
                        new ReplayRequest(ReplayFrom.TIMESTAMP, Instant.now().plusSeconds(3600)));

        assertThat(response.rowsDeleted()).isZero();
        assertThat(analyticsService.summary().orders()).isEqualTo(25);
        assertThat(analyticsService.topCustomers(3)).hasSize(3);
    }

    private void awaitOrders(long expected) {
        await().atMost(WAIT)
                .untilAsserted(
                        () -> assertThat(analyticsService.summary().orders()).isEqualTo(expected));
    }

    private static void publish(String batch, int count) {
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
            for (int i = 0; i < count; i++) {
                OrderPlaced order =
                        OrderPlaced.newBuilder()
                                .setEventId("evt-" + batch + i)
                                .setOccurredAt(Instant.now())
                                .setOrderId("ord-" + batch + i)
                                .setCustomerId("cust-" + (i % 7))
                                .setItems(
                                        List.of(
                                                OrderItem.newBuilder()
                                                        .setSku("SKU-1")
                                                        .setQuantity(1)
                                                        .setUnitPriceCents(100 + i)
                                                        .build()))
                                .setTotalCents(100 + i)
                                .build();
                producer.send(
                        new ProducerRecord<>(Topics.ORDERS_PLACED, order.getCustomerId(), order));
            }
            producer.flush();
        }
    }
}
