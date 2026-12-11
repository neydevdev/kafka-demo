package dev.kafkademo.compare.broker;

import dev.kafkademo.compare.config.CompareNames;
import dev.kafkademo.compare.config.CompareProperties;
import dev.kafkademo.compare.exception.ExperimentTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.springframework.amqp.core.AcknowledgeMode;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageListener;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.stereotype.Component;

/** Spring AMQP building blocks for the experiments: publish, drain, and short-lived listeners. */
@Component
public class RabbitLab {

    public static final String KEY_HEADER = "key";

    private final RabbitTemplate template;
    private final AmqpAdmin admin;
    private final ConnectionFactory connectionFactory;
    private final CompareProperties properties;

    public RabbitLab(
            RabbitTemplate template,
            AmqpAdmin admin,
            ConnectionFactory connectionFactory,
            CompareProperties properties) {
        this.template = template;
        this.admin = admin;
        this.connectionFactory = connectionFactory;
        this.properties = properties;
    }

    public AmqpAdmin admin() {
        return admin;
    }

    /** Publishes each message as a persistent message tagged with its key and the run id. */
    public void publish(
            String exchange, String routingKey, List<KeyedValue> messages, String runId) {
        for (KeyedValue message : messages) {
            template.send(exchange, routingKey, toMessage(message, runId));
        }
    }

    /** Sends one already-built message, for listeners that forward what they received. */
    public void send(String exchange, String routingKey, Message message) {
        template.send(exchange, routingKey, message);
    }

    /**
     * Takes messages off the queue with basic.get until {@code expected} have arrived. Each one is
     * acknowledged on receipt, which for a classic queue means it is deleted.
     */
    public List<Message> drain(String queue, int expected) {
        List<Message> messages = new ArrayList<>();
        long deadline = System.nanoTime() + properties.receiveTimeout().toNanos();
        while (messages.size() < expected) {
            if (System.nanoTime() > deadline) {
                throw new ExperimentTimeoutException(
                        "RabbitMQ queue " + queue,
                        messages.size(),
                        expected,
                        properties.receiveTimeout());
            }
            Message message = template.receive(queue, 200);
            if (message != null) {
                messages.add(message);
            }
        }
        return messages;
    }

    /** Takes whatever arrives on the queue during the quiet period and returns how many. */
    public int drainQuietly(String queue) {
        int count = 0;
        long deadline = System.nanoTime() + properties.quietPeriod().toNanos();
        while (System.nanoTime() < deadline) {
            if (template.receive(queue, 100) != null) {
                count++;
            }
        }
        return count;
    }

    /**
     * Starts a push consumer (basic.consume) on the queue with the given number of channels. The
     * container acknowledges each message after the listener returns; a listener exception rejects
     * it without requeue, so a queue with a dead-letter exchange routes it there.
     */
    public SimpleMessageListenerContainer listen(
            String queue,
            int consumers,
            int prefetch,
            Map<String, Object> consumerArguments,
            MessageListener listener) {
        SimpleMessageListenerContainer container =
                new SimpleMessageListenerContainer(connectionFactory);
        container.setQueueNames(queue);
        container.setConcurrentConsumers(consumers);
        container.setPrefetchCount(prefetch);
        container.setAcknowledgeMode(AcknowledgeMode.AUTO);
        container.setDefaultRequeueRejected(false);
        container.setConsumerArguments(consumerArguments);
        container.setMessageListener(listener);
        container.afterPropertiesSet();
        container.start();
        return container;
    }

    public static String runId(Message message) {
        Object runId = message.getMessageProperties().getHeader(CompareNames.RUN_ID_HEADER);
        return runId == null ? "" : runId.toString();
    }

    public static String key(Message message) {
        Object key = message.getMessageProperties().getHeader(KEY_HEADER);
        return key == null ? "" : key.toString();
    }

    public static String body(Message message) {
        return new String(message.getBody(), StandardCharsets.UTF_8);
    }

    public static Message toMessage(KeyedValue message, String runId) {
        return MessageBuilder.withBody(message.value().getBytes(StandardCharsets.UTF_8))
                .setContentType(MessageProperties.CONTENT_TYPE_TEXT_PLAIN)
                .setHeader(KEY_HEADER, message.key())
                .setHeader(CompareNames.RUN_ID_HEADER, runId)
                .build();
    }
}
