package dev.kafkademo.streams.topology;

import dev.kafkademo.events.Topics;
import dev.kafkademo.events.avro.CountryStats;
import dev.kafkademo.events.avro.Customer;
import dev.kafkademo.events.avro.EnrichedOrder;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.events.avro.PaymentProcessed;
import java.time.Duration;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.JoinWindows;
import org.apache.kafka.streams.kstream.Joined;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.kstream.StreamJoined;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.WindowStore;

/**
 * The whole stream processing job, in four steps:
 *
 * <ol>
 *   <li><b>Stream-table join.</b> Each order meets the latest state of its customer. Orders and
 *       customers are both keyed by customerId with 6 partitions (co-partitioned), so the lookup is
 *       local: no network call, no database.
 *   <li><b>Re-key.</b> Orders and payments are re-keyed by orderId. Kafka Streams writes them to
 *       repartition topics so an order and its payment end up in the same task.
 *   <li><b>Stream-stream join.</b> An order and its payment are matched if they are at most 5
 *       minutes apart. The result goes to orders.enriched.v1, which Kafka Connect copies to
 *       Postgres and OpenSearch.
 *   <li><b>Windowed aggregation.</b> Approved orders are counted per country per 1-minute window.
 *       The running totals live in a local state store (queryable over REST) backed by a changelog
 *       topic, and every update goes to order-stats.v1.
 * </ol>
 */
public final class OrderEnrichmentTopology {

    public static final String COUNTRY_STATS_STORE = "country-stats";
    public static final Duration JOIN_WINDOW = Duration.ofMinutes(5);
    public static final Duration STATS_WINDOW = Duration.ofMinutes(1);
    static final Duration JOIN_GRACE = Duration.ofMinutes(1);
    static final Duration STATS_GRACE = Duration.ofSeconds(30);
    static final String APPROVED = "APPROVED";

    private OrderEnrichmentTopology() {}

    public static void build(StreamsBuilder builder, AvroSerdes serdes) {
        Serde<String> keys = Serdes.String();

        KTable<String, Customer> customers =
                builder.table(
                        Topics.CUSTOMERS,
                        Consumed.with(keys, serdes.customer()).withName("customers-source"),
                        Materialized.as("customers"));
        KStream<String, OrderPlaced> orders =
                builder.stream(
                        Topics.ORDERS_PLACED,
                        Consumed.with(keys, serdes.order()).withName("orders-source"));
        KStream<String, PaymentProcessed> payments =
                builder.stream(
                        Topics.PAYMENTS_PROCESSED,
                        Consumed.with(keys, serdes.payment()).withName("payments-source"));

        // 1. Stream-table join, local because both sides are keyed by customerId.
        KStream<String, EnrichedOrder> ordersWithCustomer =
                orders.leftJoin(
                        customers,
                        EnrichmentMapper::withCustomer,
                        Joined.with(keys, serdes.order(), serdes.customer())
                                .withName("order-customer-join"));

        // 2. Re-key both sides by orderId.
        KStream<String, EnrichedOrder> ordersByOrderId =
                ordersWithCustomer
                        .selectKey((customerId, order) -> order.getOrderId(), Named.as("order-key"))
                        .repartition(
                                Repartitioned.with(keys, serdes.enriched())
                                        .withName("orders-by-order-id"));
        KStream<String, PaymentProcessed> paymentsByOrderId =
                payments.selectKey(
                                (customerId, payment) -> payment.getOrderId(),
                                Named.as("payment-key"))
                        .repartition(
                                Repartitioned.with(keys, serdes.payment())
                                        .withName("payments-by-order-id"));

        // 3. Stream-stream join inside a time window.
        KStream<String, EnrichedOrder> enriched =
                ordersByOrderId.join(
                        paymentsByOrderId,
                        EnrichmentMapper::withPayment,
                        JoinWindows.ofTimeDifferenceAndGrace(JOIN_WINDOW, JOIN_GRACE),
                        StreamJoined.with(keys, serdes.enriched(), serdes.payment())
                                .withName("order-payment-join")
                                .withStoreName("order-payment-join"));
        enriched.to(
                Topics.ORDERS_ENRICHED,
                Produced.with(keys, serdes.enriched()).withName("enriched-sink"));

        // 4. Windowed aggregation of approved orders per country.
        enriched.filter(
                        (orderId, order) -> APPROVED.equals(order.getPaymentStatus()),
                        Named.as("approved-only"))
                .groupBy(
                        (orderId, order) -> EnrichmentMapper.countryOf(order),
                        Grouped.with("by-country", keys, serdes.enriched()))
                .windowedBy(TimeWindows.ofSizeAndGrace(STATS_WINDOW, STATS_GRACE))
                .aggregate(
                        EnrichmentMapper::emptyStats,
                        EnrichmentMapper::add,
                        Named.as("country-totals"),
                        Materialized.<String, CountryStats, WindowStore<Bytes, byte[]>>as(
                                        COUNTRY_STATS_STORE)
                                .withKeySerde(keys)
                                .withValueSerde(serdes.stats()))
                .toStream(Named.as("country-totals-changes"))
                .map(
                        (window, stats) ->
                                KeyValue.pair(
                                        window.key() + "@" + window.window().startTime(),
                                        EnrichmentMapper.inWindow(
                                                stats,
                                                window.window().startTime(),
                                                window.window().endTime())),
                        Named.as("with-window"))
                .to(Topics.ORDER_STATS, Produced.with(keys, serdes.stats()).withName("stats-sink"));
    }
}
