package dev.kafkademo.order.integration;

import static org.assertj.core.api.Assertions.assertThat;

import dev.kafkademo.events.AvroTrustedPackages;
import dev.kafkademo.events.Topics;
import dev.kafkademo.events.avro.Customer;
import dev.kafkademo.events.avro.CustomerTier;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.order.dto.CreateOrderRequest;
import dev.kafkademo.order.dto.CustomerPublishedResponse;
import dev.kafkademo.order.dto.DuplicateOrderRequest;
import dev.kafkademo.order.dto.DuplicatesSentResponse;
import dev.kafkademo.order.dto.GenerateOrdersRequest;
import dev.kafkademo.order.dto.GenerateOrdersResponse;
import dev.kafkademo.order.dto.MalformedEventRequest;
import dev.kafkademo.order.dto.MalformedSentResponse;
import dev.kafkademo.order.dto.OrderAcceptedResponse;
import dev.kafkademo.order.dto.OrderItemRequest;
import dev.kafkademo.order.dto.SeedCustomersRequest;
import dev.kafkademo.order.dto.SeedCustomersResponse;
import dev.kafkademo.order.dto.UpdateCustomerRequest;
import dev.kafkademo.order.service.CustomerService;
import dev.kafkademo.order.service.OrderService;
import dev.kafkademo.testsupport.KafkaTestInfrastructure;
import io.apicurio.registry.serde.avro.AvroKafkaDeserializer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/** Real broker and registry: the event is serialized with Avro and lands on the keyed partition. */
@SpringBootTest
class OrderPublishingIntegrationTest {

    @Autowired private OrderService orderService;
    @Autowired private CustomerService customerService;

    @DynamicPropertySource
    static void kafka(DynamicPropertyRegistry registry) {
        KafkaTestInfrastructure.registerProperties(registry);
    }

    @BeforeAll
    static void createTopic() {
        AvroTrustedPackages.register();
        KafkaTestInfrastructure.createTopic(Topics.ORDERS_PLACED, 6);
        KafkaTestInfrastructure.createTopic(Topics.CUSTOMERS, 6);
    }

    @Test
    void customersAreSeededAndUpdatedOnTheCompactedTopic() {
        SeedCustomersResponse seeded = customerService.seed(new SeedCustomersRequest(10));
        CustomerPublishedResponse updated =
                customerService.update(
                        "cust-1", new UpdateCustomerRequest("Ana", "PT", CustomerTier.GOLD));

        assertThat(seeded.perCountry()).containsEntry("BR", 2L).containsEntry("JP", 2L);
        Map<String, Customer> latest = new HashMap<>();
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
        try (KafkaConsumer<String, Customer> consumer = new KafkaConsumer<>(config)) {
            consumer.subscribe(List.of(Topics.CUSTOMERS));
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (latest.size() < 10 || !"PT".equals(country(latest.get("cust-1")))) {
                assertThat(System.nanoTime()).isLessThan(deadline);
                consumer.poll(Duration.ofMillis(500))
                        .forEach(record -> latest.put(record.key(), record.value()));
            }
        }
        assertThat(latest.get("cust-1").getTier()).isEqualTo(CustomerTier.GOLD);
        assertThat(latest.get("cust-2").getCountry()).isEqualTo("US");
        assertThat(updated.partition()).isBetween(0, 5);
    }

    private static String country(Customer customer) {
        return customer == null ? null : customer.getCountry();
    }

    @Test
    void placedOrderIsReadableAsAvroAtTheReturnedOffset() {
        OrderAcceptedResponse accepted =
                orderService.placeOrder(
                        new CreateOrderRequest(
                                "cust-avro", List.of(new OrderItemRequest("SKU-9", 3, 250))));

        ConsumerRecord<String, OrderPlaced> record =
                readAll().stream()
                        .filter(r -> r.value().getOrderId().equals(accepted.orderId()))
                        .findFirst()
                        .orElseThrow();

        assertThat(record.key()).isEqualTo("cust-avro");
        assertThat(record.partition()).isEqualTo(accepted.partition());
        assertThat(record.offset()).isEqualTo(accepted.offset());
        assertThat(record.value().getTotalCents()).isEqualTo(750);
        assertThat(record.value().getEventId()).isEqualTo(accepted.eventId());
    }

    @Test
    void sameCustomerAlwaysLandsOnTheSamePartition() {
        GenerateOrdersResponse response =
                orderService.generateOrders(new GenerateOrdersRequest(60, 6));

        assertThat(response.sent()).isEqualTo(60);
        assertThat(response.sentPerPartition().values().stream().mapToLong(Long::longValue).sum())
                .isEqualTo(60);
        Map<String, Set<Integer>> partitionsByCustomer =
                readAll().stream()
                        .filter(r -> r.key().startsWith("cust-") && !r.key().equals("cust-avro"))
                        .collect(
                                Collectors.groupingBy(
                                        ConsumerRecord::key,
                                        Collectors.mapping(
                                                ConsumerRecord::partition, Collectors.toSet())));
        assertThat(partitionsByCustomer).hasSize(6);
        assertThat(partitionsByCustomer.values()).allSatisfy(set -> assertThat(set).hasSize(1));
    }

    @Test
    void duplicatesShareTheEventIdAndSitAtConsecutiveOffsets() {
        DuplicatesSentResponse sent =
                orderService.publishDuplicates(
                        new DuplicateOrderRequest(
                                new CreateOrderRequest(
                                        "cust-dup", List.of(new OrderItemRequest("SKU-1", 1, 100))),
                                3));

        assertThat(sent.offsets()).hasSize(3);
        assertThat(sent.offsets().get(2) - sent.offsets().get(0)).isEqualTo(2);
        List<ConsumerRecord<String, OrderPlaced>> copies =
                readAll().stream()
                        .filter(r -> r.value().getEventId().equals(sent.eventId()))
                        .toList();
        assertThat(copies).hasSize(3).allMatch(r -> r.partition() == sent.partition());
    }

    @Test
    void malformedRecordIsWrittenAsRawBytes() {
        MalformedSentResponse sent =
                orderService.publishMalformed(new MalformedEventRequest("cust-poison"));

        Map<String, Object> config =
                Map.of(
                        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                        KafkaTestInfrastructure.bootstrapServers());
        try (KafkaConsumer<String, byte[]> consumer =
                new KafkaConsumer<>(
                        config, new StringDeserializer(), new ByteArrayDeserializer())) {
            TopicPartition partition = new TopicPartition(sent.topic(), sent.partition());
            consumer.assign(List.of(partition));
            consumer.seek(partition, sent.offset());
            ConsumerRecord<String, byte[]> record =
                    consumer.poll(Duration.ofSeconds(10)).records(partition).getFirst();
            assertThat(record.key()).isEqualTo("cust-poison");
            assertThat(new String(record.value(), StandardCharsets.UTF_8)).contains("not-avro");
        }
    }

    private static List<ConsumerRecord<String, OrderPlaced>> readAll() {
        Map<String, Object> config = new HashMap<>();
        config.put(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                KafkaTestInfrastructure.bootstrapServers());
        config.put(ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID());
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        // Malformed records from the poison-pill test come back with a null value and are skipped.
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        config.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, AvroKafkaDeserializer.class);
        config.put("apicurio.registry.url", KafkaTestInfrastructure.registryUrl());
        config.put("apicurio.registry.use-specific-avro-reader", true);

        List<ConsumerRecord<String, OrderPlaced>> records = new ArrayList<>();
        try (KafkaConsumer<String, OrderPlaced> consumer = new KafkaConsumer<>(config)) {
            consumer.subscribe(List.of(Topics.ORDERS_PLACED));
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            int emptyPolls = 0;
            while (System.nanoTime() < deadline && emptyPolls < 3) {
                var batch = consumer.poll(Duration.ofSeconds(1));
                if (batch.isEmpty() && !records.isEmpty()) {
                    emptyPolls++;
                }
                batch.forEach(
                        record -> {
                            if (record.value() != null) {
                                records.add(record);
                            }
                        });
            }
        }
        return records;
    }
}
