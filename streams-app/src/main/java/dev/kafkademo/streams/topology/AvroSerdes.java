package dev.kafkademo.streams.topology;

import dev.kafkademo.events.avro.CountryStats;
import dev.kafkademo.events.avro.Customer;
import dev.kafkademo.events.avro.EnrichedOrder;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.events.avro.PaymentProcessed;
import io.apicurio.registry.serde.avro.AvroSerde;
import java.util.Map;
import org.apache.kafka.common.serialization.Serde;

/**
 * One value serde per event type. Production uses Apicurio (schemas from the registry); the
 * topology test passes serdes that need no registry.
 */
public record AvroSerdes(
        Serde<OrderPlaced> order,
        Serde<PaymentProcessed> payment,
        Serde<Customer> customer,
        Serde<EnrichedOrder> enriched,
        Serde<CountryStats> stats) {

    public static AvroSerdes apicurio(String registryUrl) {
        Map<String, Object> config =
                Map.of(
                        "apicurio.registry.url", registryUrl,
                        "apicurio.registry.auto-register", true,
                        "apicurio.registry.use-specific-avro-reader", true);
        return new AvroSerdes(
                apicurio(config),
                apicurio(config),
                apicurio(config),
                apicurio(config),
                apicurio(config));
    }

    private static <T> Serde<T> apicurio(Map<String, Object> config) {
        AvroSerde<T> serde = new AvroSerde<>();
        serde.configure(config, false);
        return serde;
    }
}
