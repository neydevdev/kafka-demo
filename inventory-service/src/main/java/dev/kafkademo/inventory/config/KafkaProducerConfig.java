package dev.kafkademo.inventory.config;

import io.apicurio.registry.serde.avro.AvroKafkaSerializer;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.springframework.boot.kafka.autoconfigure.DefaultKafkaProducerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;

/**
 * The producer that forwards failed events to the retry topics and the dead-letter topic. Spring
 * Boot builds it from spring.kafka.producer.*; this only picks the value serializer.
 *
 * <p>Two kinds of value reach it. An event that failed in the listener is an OrderPlaced object and
 * is written as Avro again. A record that could not be deserialized at all has no object, only its
 * original bytes, which are written unchanged so nothing is lost.
 */
@Configuration
public class KafkaProducerConfig {

    @Bean
    public DefaultKafkaProducerFactoryCustomizer deadLetterValueSerializer() {
        return factory -> useDelegatingSerializer(factory);
    }

    @SuppressWarnings("unchecked")
    private static <K, V> void useDelegatingSerializer(DefaultKafkaProducerFactory<K, V> factory) {
        factory.setValueSerializerSupplier(() -> (Serializer<V>) valueSerializer());
    }

    static DelegatingByTypeSerializer valueSerializer() {
        Map<Class<?>, Serializer<?>> byType = new LinkedHashMap<>();
        byType.put(byte[].class, new ByteArraySerializer());
        byType.put(SpecificRecord.class, new AvroKafkaSerializer<>());
        return new DelegatingByTypeSerializer(byType, true);
    }
}
