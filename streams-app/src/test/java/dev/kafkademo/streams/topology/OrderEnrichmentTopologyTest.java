package dev.kafkademo.streams.topology;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import dev.kafkademo.events.Topics;
import dev.kafkademo.events.avro.CountryStats;
import dev.kafkademo.events.avro.Customer;
import dev.kafkademo.events.avro.CustomerTier;
import dev.kafkademo.events.avro.EnrichedOrder;
import dev.kafkademo.events.avro.OrderItem;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.events.avro.PaymentProcessed;
import dev.kafkademo.events.avro.PaymentStatus;
import dev.kafkademo.streams.dto.CountryWindowResponse;
import dev.kafkademo.streams.service.CountryStatsReader;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.state.WindowStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The whole topology, run in memory: no broker, no registry, time controlled by the test. */
class OrderEnrichmentTopologyTest {

    private static final Instant T0 = Instant.parse("2026-12-11T12:00:10Z");

    private final AvroSerdes serdes =
            new AvroSerdes(
                    TestAvroSerde.of(OrderPlaced.getClassSchema()),
                    TestAvroSerde.of(PaymentProcessed.getClassSchema()),
                    TestAvroSerde.of(Customer.getClassSchema()),
                    TestAvroSerde.of(EnrichedOrder.getClassSchema()),
                    TestAvroSerde.of(CountryStats.getClassSchema()));

    private TopologyTestDriver driver;
    private TestInputTopic<String, Customer> customers;
    private TestInputTopic<String, OrderPlaced> orders;
    private TestInputTopic<String, PaymentProcessed> payments;
    private TestOutputTopic<String, EnrichedOrder> enriched;
    private TestOutputTopic<String, CountryStats> stats;

    @BeforeEach
    void startDriver() {
        StreamsBuilder builder = new StreamsBuilder();
        OrderEnrichmentTopology.build(builder, serdes);
        Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "topology-test");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
        config.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        driver = new TopologyTestDriver(builder.build(), config);

        StringSerializer keyOut = new StringSerializer();
        customers =
                driver.createInputTopic(Topics.CUSTOMERS, keyOut, serdes.customer().serializer());
        orders = driver.createInputTopic(Topics.ORDERS_PLACED, keyOut, serdes.order().serializer());
        payments =
                driver.createInputTopic(
                        Topics.PAYMENTS_PROCESSED, keyOut, serdes.payment().serializer());
        StringDeserializer keyIn = new StringDeserializer();
        enriched =
                driver.createOutputTopic(
                        Topics.ORDERS_ENRICHED, keyIn, serdes.enriched().deserializer());
        stats = driver.createOutputTopic(Topics.ORDER_STATS, keyIn, serdes.stats().deserializer());
    }

    @AfterEach
    void closeDriver() {
        driver.close();
    }

    @Test
    void orderIsJoinedWithItsCustomerAndPayment() {
        customers.pipeInput("cust-1", customer("cust-1", "Ana", "BR"), T0);
        orders.pipeInput("cust-1", order("ord-1", "cust-1", 2, 500), T0.plusSeconds(1));
        payments.pipeInput(
                "cust-1", payment("ord-1", "cust-1", PaymentStatus.APPROVED), T0.plusSeconds(2));

        KeyValue<String, EnrichedOrder> result = enriched.readKeyValue();

        assertThat(result.key).isEqualTo("ord-1");
        assertThat(result.value.getCustomerName()).isEqualTo("Ana");
        assertThat(result.value.getCountry()).isEqualTo("BR");
        assertThat(result.value.getTier()).isEqualTo("GOLD");
        assertThat(result.value.getItemCount()).isEqualTo(2);
        assertThat(result.value.getTotalCents()).isEqualTo(1_000);
        assertThat(result.value.getPaymentStatus()).isEqualTo("APPROVED");
        assertThat(result.value.getPaidAt()).isEqualTo(T0.plusSeconds(2));
    }

    @Test
    void paymentCanArriveBeforeTheOrder() {
        payments.pipeInput("cust-1", payment("ord-1", "cust-1", PaymentStatus.APPROVED), T0);
        orders.pipeInput("cust-1", order("ord-1", "cust-1", 1, 100), T0.plusSeconds(3));

        assertThat(enriched.readValue().getOrderId()).isEqualTo("ord-1");
    }

    @Test
    void customerUpdateAppliesToLaterOrdersOnly() {
        customers.pipeInput("cust-1", customer("cust-1", "Ana", "BR"), T0);
        orders.pipeInput("cust-1", order("ord-1", "cust-1", 1, 100), T0.plusSeconds(1));
        customers.pipeInput("cust-1", customer("cust-1", "Ana", "PT"), T0.plusSeconds(2));
        orders.pipeInput("cust-1", order("ord-2", "cust-1", 1, 100), T0.plusSeconds(3));
        payments.pipeInput(
                "cust-1", payment("ord-1", "cust-1", PaymentStatus.APPROVED), T0.plusSeconds(4));
        payments.pipeInput(
                "cust-1", payment("ord-2", "cust-1", PaymentStatus.APPROVED), T0.plusSeconds(5));

        assertThat(enriched.readValuesToList())
                .extracting(EnrichedOrder::getOrderId, EnrichedOrder::getCountry)
                .containsExactly(tuple("ord-1", "BR"), tuple("ord-2", "PT"));
    }

    @Test
    void unknownCustomerStillFlowsThrough() {
        orders.pipeInput("cust-9", order("ord-1", "cust-9", 1, 100), T0);
        payments.pipeInput(
                "cust-9", payment("ord-1", "cust-9", PaymentStatus.APPROVED), T0.plusSeconds(1));

        EnrichedOrder result = enriched.readValue();
        assertThat(result.getCountry()).isNull();
        assertThat(result.getCustomerName()).isNull();
        assertThat(stats.readKeyValue().key).startsWith("UNKNOWN@");
    }

    @Test
    void paymentOutsideTheJoinWindowIsNotMatched() {
        orders.pipeInput("cust-1", order("ord-1", "cust-1", 1, 100), T0);
        payments.pipeInput(
                "cust-1",
                payment("ord-1", "cust-1", PaymentStatus.APPROVED),
                T0.plus(OrderEnrichmentTopology.JOIN_WINDOW).plusSeconds(1));

        assertThat(enriched.isEmpty()).isTrue();
    }

    @Test
    void countsApprovedOrdersPerCountryPerMinute() {
        customers.pipeInput("cust-1", customer("cust-1", "Ana", "BR"), T0);
        customers.pipeInput("cust-2", customer("cust-2", "Bo", "US"), T0);
        placeAndPay("ord-1", "cust-1", 1_000, PaymentStatus.APPROVED, T0.plusSeconds(1));
        placeAndPay("ord-2", "cust-1", 500, PaymentStatus.APPROVED, T0.plusSeconds(5));
        placeAndPay("ord-3", "cust-2", 700, PaymentStatus.APPROVED, T0.plusSeconds(6));
        placeAndPay("ord-4", "cust-1", 9_999, PaymentStatus.DECLINED, T0.plusSeconds(7));
        placeAndPay("ord-5", "cust-1", 200, PaymentStatus.APPROVED, T0.plusSeconds(65));

        List<KeyValue<String, CountryStats>> updates = stats.readKeyValuesToList();
        KeyValue<String, CountryStats> lastBrInFirstMinute = updates.get(2 - 1);
        assertThat(lastBrInFirstMinute.key).isEqualTo("BR@2026-12-11T12:00:00Z");
        assertThat(lastBrInFirstMinute.value.getOrders()).isEqualTo(2);
        assertThat(lastBrInFirstMinute.value.getRevenueCents()).isEqualTo(1_500);
        assertThat(lastBrInFirstMinute.value.getWindowEnd())
                .isEqualTo(Instant.parse("2026-12-11T12:01:00Z"));
        assertThat(updates).hasSize(4);

        WindowStore<String, CountryStats> store =
                driver.getWindowStore(OrderEnrichmentTopology.COUNTRY_STATS_STORE);
        List<CountryWindowResponse> windows =
                CountryStatsReader.read(store, T0.minusSeconds(60), T0.plusSeconds(120));
        assertThat(windows)
                .extracting(
                        CountryWindowResponse::country,
                        CountryWindowResponse::orders,
                        CountryWindowResponse::revenueCents)
                .containsExactly(
                        tuple("BR", 1L, 200L), tuple("BR", 2L, 1_500L), tuple("US", 1L, 700L));
    }

    private void placeAndPay(
            String orderId, String customerId, long cents, PaymentStatus status, Instant at) {
        orders.pipeInput(customerId, order(orderId, customerId, 1, cents), at);
        payments.pipeInput(
                customerId, payment(orderId, customerId, status), at.plus(Duration.ofMillis(300)));
    }

    private static Customer customer(String id, String name, String country) {
        return Customer.newBuilder()
                .setCustomerId(id)
                .setName(name)
                .setCountry(country)
                .setTier(CustomerTier.GOLD)
                .build();
    }

    private static OrderPlaced order(String orderId, String customerId, int quantity, long price) {
        return OrderPlaced.newBuilder()
                .setEventId("evt-" + orderId)
                .setOccurredAt(T0)
                .setOrderId(orderId)
                .setCustomerId(customerId)
                .setItems(
                        List.of(
                                OrderItem.newBuilder()
                                        .setSku("SKU-1")
                                        .setQuantity(quantity)
                                        .setUnitPriceCents(price)
                                        .build()))
                .setTotalCents(quantity * price)
                .build();
    }

    private static PaymentProcessed payment(
            String orderId, String customerId, PaymentStatus status) {
        return PaymentProcessed.newBuilder()
                .setEventId("pay-evt-" + orderId)
                .setOccurredAt(T0.plusSeconds(2))
                .setPaymentId("pay-" + orderId)
                .setOrderId(orderId)
                .setCustomerId(customerId)
                .setAmountCents(0)
                .setStatus(status)
                .build();
    }
}
