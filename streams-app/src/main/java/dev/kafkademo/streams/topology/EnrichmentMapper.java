package dev.kafkademo.streams.topology;

import dev.kafkademo.events.avro.CountryStats;
import dev.kafkademo.events.avro.Customer;
import dev.kafkademo.events.avro.EnrichedOrder;
import dev.kafkademo.events.avro.OrderItem;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.events.avro.PaymentProcessed;
import java.time.Instant;

/** The joiners and the aggregator of the topology. Pure functions: easy to test on their own. */
public final class EnrichmentMapper {

    static final String UNKNOWN_COUNTRY = "UNKNOWN";

    private EnrichmentMapper() {}

    /** Order plus the customer's latest state; {@code customer} is null for an unknown customer. */
    public static EnrichedOrder withCustomer(OrderPlaced order, Customer customer) {
        return EnrichedOrder.newBuilder()
                .setOrderId(order.getOrderId())
                .setCustomerId(order.getCustomerId())
                .setCustomerName(customer == null ? null : customer.getName())
                .setCountry(customer == null ? null : customer.getCountry())
                .setTier(customer == null ? null : customer.getTier().name())
                .setItemCount(order.getItems().stream().mapToInt(OrderItem::getQuantity).sum())
                .setTotalCents(order.getTotalCents())
                .setCurrency(order.getCurrency())
                .setPlacedAt(order.getOccurredAt())
                .build();
    }

    public static EnrichedOrder withPayment(EnrichedOrder order, PaymentProcessed payment) {
        return EnrichedOrder.newBuilder(order)
                .setPaymentStatus(payment.getStatus().name())
                .setPaidAt(payment.getOccurredAt())
                .build();
    }

    public static String countryOf(EnrichedOrder order) {
        return order.getCountry() == null ? UNKNOWN_COUNTRY : order.getCountry();
    }

    /** Starting value of each window; the window bounds are set when the result is emitted. */
    public static CountryStats emptyStats() {
        return CountryStats.newBuilder()
                .setCountry(UNKNOWN_COUNTRY)
                .setWindowStart(Instant.EPOCH)
                .setWindowEnd(Instant.EPOCH)
                .setOrders(0)
                .setRevenueCents(0)
                .build();
    }

    public static CountryStats add(String country, EnrichedOrder order, CountryStats stats) {
        return CountryStats.newBuilder(stats)
                .setCountry(country)
                .setOrders(stats.getOrders() + 1)
                .setRevenueCents(stats.getRevenueCents() + order.getTotalCents())
                .build();
    }

    public static CountryStats inWindow(CountryStats stats, Instant start, Instant end) {
        return CountryStats.newBuilder(stats).setWindowStart(start).setWindowEnd(end).build();
    }
}
