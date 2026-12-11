package dev.kafkademo.dlq.service;

import io.apicurio.registry.serde.avro.AvroKafkaDeserializer;
import jakarta.annotation.PreDestroy;
import java.util.Map;
import java.util.Optional;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.header.Headers;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Turns a dead letter's bytes into readable JSON using the writer schema from the registry. It
 * reads generic records, so dlq-admin does not need the event classes to show any event.
 */
@Component
public class PayloadDecoder {

    private final AvroKafkaDeserializer<GenericRecord> deserializer = new AvroKafkaDeserializer<>();

    public PayloadDecoder(@Value("${app.schema-registry-url}") String registryUrl) {
        deserializer.configure(
                Map.of(
                        "apicurio.registry.url",
                        registryUrl,
                        "apicurio.registry.use-specific-avro-reader",
                        false),
                false);
    }

    /** The payload as JSON, or empty when the bytes are not Avro this registry knows. */
    public Optional<String> toJson(String topic, Headers headers, byte[] payload) {
        if (payload == null || payload.length == 0) {
            return Optional.empty();
        }
        try {
            return Optional.ofNullable(deserializer.deserialize(topic, headers, payload))
                    .map(GenericRecord::toString);
        } catch (RuntimeException e) {
            return Optional.empty();
        }
    }

    @PreDestroy
    void close() {
        deserializer.close();
    }
}
