package dev.kafkademo.compare.config;

import java.util.ArrayList;
import java.util.List;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarable;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.FanoutExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * The RabbitMQ side of every experiment. The auto-configured AmqpAdmin declares these on first
 * connection; declaring is idempotent, so restarts are safe.
 */
@Configuration
public class RabbitTopologyConfig {

    @Bean
    Declarables pubSubTopology() {
        FanoutExchange exchange = new FanoutExchange(CompareNames.PUBSUB_EXCHANGE, true, false);
        List<Declarable> declarables = new ArrayList<>();
        declarables.add(exchange);
        for (int i = 1; i <= CompareNames.MAX_SUBSCRIBERS; i++) {
            Queue queue = QueueBuilder.durable(CompareNames.pubsubQueue(i)).build();
            declarables.add(queue);
            declarables.add(BindingBuilder.bind(queue).to(exchange));
        }
        return new Declarables(declarables);
    }

    @Bean
    Declarables orderingTopology() {
        return new Declarables(
                QueueBuilder.durable(CompareNames.WORK_QUEUE).build(),
                QueueBuilder.durable(CompareNames.SINGLE_ACTIVE_QUEUE)
                        .singleActiveConsumer()
                        .build());
    }

    @Bean
    Declarables replayTopology() {
        return new Declarables(
                QueueBuilder.durable(CompareNames.REPLAY_CLASSIC_QUEUE).build(),
                QueueBuilder.durable(CompareNames.REPLAY_STREAM_QUEUE).stream().build());
    }

    /**
     * Delayed retry without a plugin: main rejects to the wait exchange, the wait queue holds the
     * message for retry-delay (TTL), then dead-letters it back to main. The listener decides when
     * to stop and publishes to parking instead.
     */
    @Bean
    Declarables retryTopology(CompareProperties properties) {
        DirectExchange exchange = new DirectExchange(CompareNames.RETRY_EXCHANGE, true, false);
        DirectExchange waitExchange =
                new DirectExchange(CompareNames.RETRY_WAIT_EXCHANGE, true, false);
        Queue main =
                QueueBuilder.durable(CompareNames.RETRY_MAIN_QUEUE)
                        .deadLetterExchange(CompareNames.RETRY_WAIT_EXCHANGE)
                        .build();
        Queue wait =
                QueueBuilder.durable(CompareNames.RETRY_WAIT_QUEUE)
                        .ttl((int) properties.retryDelay().toMillis())
                        .deadLetterExchange(CompareNames.RETRY_EXCHANGE)
                        .deadLetterRoutingKey(CompareNames.RETRY_MAIN_KEY)
                        .build();
        Queue parking = QueueBuilder.durable(CompareNames.RETRY_PARKING_QUEUE).build();
        Binding mainBinding =
                BindingBuilder.bind(main).to(exchange).with(CompareNames.RETRY_MAIN_KEY);
        Binding parkingBinding =
                BindingBuilder.bind(parking).to(exchange).with(CompareNames.RETRY_PARKING_KEY);
        Binding waitBinding =
                BindingBuilder.bind(wait).to(waitExchange).with(CompareNames.RETRY_MAIN_KEY);
        return new Declarables(
                exchange,
                waitExchange,
                main,
                wait,
                parking,
                mainBinding,
                parkingBinding,
                waitBinding);
    }
}
