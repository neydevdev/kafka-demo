package dev.kafkademo.analytics.config;

import dev.kafkademo.kafka.ConsumptionStats;
import dev.kafkademo.kafka.RebalanceTracker;
import org.apache.kafka.clients.admin.Admin;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;

/**
 * Listener containers built from Spring Boot's spring.kafka.* settings, plus a rebalance listener
 * that logs and records which partitions this instance owns.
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
        factory.getContainerProperties().setConsumerRebalanceListener(new RebalanceTracker(stats));
        return factory;
    }

    /** Admin client for rewinding the group's committed offsets during a replay. */
    @Bean(destroyMethod = "close")
    public Admin kafkaAdminClient(KafkaAdmin kafkaAdmin) {
        return Admin.create(kafkaAdmin.getConfigurationProperties());
    }
}
