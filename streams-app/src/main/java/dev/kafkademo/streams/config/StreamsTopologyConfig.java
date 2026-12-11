package dev.kafkademo.streams.config;

import dev.kafkademo.streams.topology.AvroSerdes;
import dev.kafkademo.streams.topology.OrderEnrichmentTopology;
import java.time.Clock;
import org.apache.kafka.streams.StreamsBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.config.KafkaStreamsInfrastructureCustomizer;
import org.springframework.kafka.config.StreamsBuilderFactoryBeanConfigurer;

/**
 * Spring Boot builds the KafkaStreams instance from spring.kafka.streams.*; this adds the topology.
 * Spring starts it with the application and closes it on shutdown.
 */
@Configuration
@EnableKafkaStreams
public class StreamsTopologyConfig {

    @Bean
    public AvroSerdes avroSerdes(@Value("${app.schema-registry-url}") String registryUrl) {
        return AvroSerdes.apicurio(registryUrl);
    }

    @Bean
    public StreamsBuilderFactoryBeanConfigurer orderEnrichmentTopology(AvroSerdes serdes) {
        return factoryBean ->
                factoryBean.setInfrastructureCustomizer(
                        new KafkaStreamsInfrastructureCustomizer() {
                            @Override
                            public void configureBuilder(StreamsBuilder builder) {
                                OrderEnrichmentTopology.build(builder, serdes);
                            }
                        });
    }

    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }
}
