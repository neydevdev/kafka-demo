package dev.kafkademo.dlq.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import dev.kafkademo.events.AvroTrustedPackages;
import dev.kafkademo.events.Topics;
import dev.kafkademo.events.avro.OrderItem;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.testsupport.KafkaTestInfrastructure;
import dev.kafkademo.testsupport.PostgresTestInfrastructure;
import io.apicurio.registry.serde.avro.AvroKafkaSerializer;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;

/**
 * Dead letters written the way Spring Kafka writes them (bytes plus failure headers), then listed,
 * inspected, replayed and discarded through the REST API.
 */
@SpringBootTest
@AutoConfigureMockMvc
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class DeadLetterAdminIntegrationTest {

    private static RecordMetadata validLetter;
    private static RecordMetadata malformedLetter;

    @Autowired private MockMvc mvc;

    @DynamicPropertySource
    static void infrastructure(DynamicPropertyRegistry registry) {
        KafkaTestInfrastructure.registerProperties(registry);
        PostgresTestInfrastructure.registerProperties(registry);
    }

    @BeforeAll
    static void writeDeadLetters() throws Exception {
        AvroTrustedPackages.register();
        KafkaTestInfrastructure.createTopic(Topics.ORDERS_PLACED, 6);
        KafkaTestInfrastructure.createTopic(Topics.ORDERS_PLACED_DLT, 6);

        byte[] avro;
        try (AvroKafkaSerializer<OrderPlaced> serializer = new AvroKafkaSerializer<>()) {
            serializer.configure(
                    Map.of(
                            "apicurio.registry.url",
                            KafkaTestInfrastructure.registryUrl(),
                            "apicurio.registry.auto-register",
                            true),
                    false);
            avro = serializer.serialize(Topics.ORDERS_PLACED, order());
        }
        byte[] garbage = "not avro".getBytes(StandardCharsets.UTF_8);

        try (KafkaProducer<String, byte[]> producer =
                new KafkaProducer<>(
                        Map.of(
                                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                                KafkaTestInfrastructure.bootstrapServers()),
                        new StringSerializer(),
                        new ByteArraySerializer())) {
            validLetter =
                    producer.send(deadLetter("cust-dlq", avro, "dev.example.Timeout", "timed out"))
                            .get(10, TimeUnit.SECONDS);
            malformedLetter =
                    producer.send(
                                    deadLetter(
                                            "cust-garbage",
                                            garbage,
                                            "org.springframework.kafka.support.serializer.DeserializationException",
                                            "failed to deserialize"))
                            .get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    @Order(1)
    void listsDeadLettersWithTheirFailureDetails() throws Exception {
        mvc.perform(get("/api/v1/dead-letters").param("status", "PENDING"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.topic").value(Topics.ORDERS_PLACED_DLT))
                .andExpect(jsonPath("$.count").value(2));

        mvc.perform(get(path(validLetter)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.key").value("cust-dlq"))
                .andExpect(jsonPath("$.originalTopic").value(Topics.ORDERS_PLACED))
                .andExpect(jsonPath("$.originalPartition").value(2))
                .andExpect(jsonPath("$.originalOffset").value(41))
                .andExpect(jsonPath("$.exception").value("dev.example.Timeout"))
                .andExpect(jsonPath("$.reason").value("timed out"))
                .andExpect(jsonPath("$.decodable").value(true))
                .andExpect(jsonPath("$.payload").value(containsString("ord-dlq")))
                .andExpect(jsonPath("$.status").value("PENDING"));

        mvc.perform(get(path(malformedLetter)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.decodable").value(false))
                .andExpect(jsonPath("$.payload").doesNotExist());
    }

    @Test
    @Order(2)
    void replaySendsTheOriginalBytesBackWithoutFailureHeaders() throws Exception {
        mvc.perform(post(path(validLetter) + "/replay"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("REPLAYED"))
                .andExpect(jsonPath("$.targetTopic").value(Topics.ORDERS_PLACED));

        ConsumerRecord<String, byte[]> replayed = lastRecordWithKey("cust-dlq");
        Headers headers = replayed.headers();
        assertThat(headers.lastHeader(KafkaHeaders.ORIGINAL_TOPIC)).isNull();
        assertThat(headers.lastHeader("retry_topic-attempts")).isNull();
        assertThat(new String(headers.lastHeader("traceparent").value(), StandardCharsets.UTF_8))
                .isEqualTo("00-trace-span-01");
    }

    @Test
    @Order(3)
    void aDeadLetterCanOnlyBeHandledOnce() throws Exception {
        mvc.perform(post(path(validLetter) + "/replay"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode").value("DEAD_LETTER_ALREADY_HANDLED"))
                .andExpect(jsonPath("$.detail").value(containsString("replayed")));
        mvc.perform(post(path(validLetter) + "/discard")).andExpect(status().isConflict());
    }

    @Test
    @Order(4)
    void malformedLetterCannotBeReplayedOnlyDiscarded() throws Exception {
        mvc.perform(post(path(malformedLetter) + "/replay"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode").value("PAYLOAD_UNDECODABLE"));

        mvc.perform(post(path(malformedLetter) + "/discard"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("DISCARDED"));

        mvc.perform(get("/api/v1/dead-letters").param("status", "PENDING"))
                .andExpect(jsonPath("$.count").value(0));
        mvc.perform(get("/api/v1/dead-letters"))
                .andExpect(jsonPath("$.count").value(2))
                .andExpect(jsonPath("$.deadLetters[?(@.status == 'DISCARDED')]").isNotEmpty());
    }

    @Test
    @Order(5)
    void unknownPositionIsNotFound() throws Exception {
        mvc.perform(get("/api/v1/dead-letters/0/999999"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.errorCode").value("DEAD_LETTER_NOT_FOUND"));
        mvc.perform(get("/api/v1/dead-letters/99/0")).andExpect(status().isNotFound());
        mvc.perform(post("/api/v1/dead-letters/0/999999/discard")).andExpect(status().isNotFound());
    }

    private static String path(RecordMetadata letter) {
        return "/api/v1/dead-letters/" + letter.partition() + "/" + letter.offset();
    }

    private static ProducerRecord<String, byte[]> deadLetter(
            String key, byte[] value, String exception, String message) {
        ProducerRecord<String, byte[]> record =
                new ProducerRecord<>(Topics.ORDERS_PLACED_DLT, key, value);
        record.headers()
                .add(KafkaHeaders.ORIGINAL_TOPIC, utf8(Topics.ORDERS_PLACED))
                .add(
                        KafkaHeaders.ORIGINAL_PARTITION,
                        ByteBuffer.allocate(Integer.BYTES).putInt(2).array())
                .add(
                        KafkaHeaders.ORIGINAL_OFFSET,
                        ByteBuffer.allocate(Long.BYTES).putLong(41).array())
                .add(KafkaHeaders.EXCEPTION_CAUSE_FQCN, utf8(exception))
                .add(KafkaHeaders.EXCEPTION_MESSAGE, utf8(message))
                .add("retry_topic-attempts", ByteBuffer.allocate(Integer.BYTES).putInt(4).array())
                .add("traceparent", utf8("00-trace-span-01"));
        return record;
    }

    private static ConsumerRecord<String, byte[]> lastRecordWithKey(String key) {
        try (KafkaConsumer<String, byte[]> consumer =
                new KafkaConsumer<>(
                        Map.of(
                                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                                KafkaTestInfrastructure.bootstrapServers()),
                        new StringDeserializer(),
                        new ByteArrayDeserializer())) {
            List<TopicPartition> partitions =
                    consumer.partitionsFor(Topics.ORDERS_PLACED).stream()
                            .map(info -> new TopicPartition(Topics.ORDERS_PLACED, info.partition()))
                            .toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            ConsumerRecord<String, byte[]> found = null;
            for (int i = 0; i < 10; i++) {
                for (ConsumerRecord<String, byte[]> record :
                        consumer.poll(Duration.ofMillis(500))) {
                    if (key.equals(record.key())) {
                        found = record;
                    }
                }
            }
            assertThat(found).as("replayed record with key " + key).isNotNull();
            return found;
        }
    }

    private static byte[] utf8(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static OrderPlaced order() {
        return OrderPlaced.newBuilder()
                .setEventId("evt-dlq")
                .setOccurredAt(Instant.parse("2026-12-10T12:00:00Z"))
                .setOrderId("ord-dlq")
                .setCustomerId("cust-dlq")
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
