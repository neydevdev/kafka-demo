package dev.kafkademo.inventory.config;

import dev.kafkademo.events.Topics;
import dev.kafkademo.kafka.ConsumptionStats;
import dev.kafkademo.kafka.RebalanceTracker;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;

/**
 * Listener containers built from Spring Boot's spring.kafka.* settings, plus a rebalance listener
 * that logs and records which partitions of orders.placed.v1 this instance owns. The retry and
 * dead-letter topics use the same factory but are left out of those stats.
 */
@Configuration
public class KafkaConsumerConfig {

    @Bean
    public ConsumptionStats consumptionStats(
            @Value("${app.consumer.instance-id}") String instanceId,
            @Value("${spring.kafka.consumer.group-id}") String groupId) {
        return new ConsumptionStats(instanceId, groupId);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object> kafkaListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<Object, Object> consumerFactory,
            ConsumptionStats stats) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        configurer.configure(factory, consumerFactory);
        factory.getContainerProperties()
                .setConsumerRebalanceListener(
                        new RebalanceTracker(stats, Topics.ORDERS_PLACED::equals));
        return factory;
    }
}
