package dev.kafkademo.notification.listener;

import dev.kafkademo.events.Topics;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.kafka.ConsumptionStats;
import dev.kafkademo.notification.service.NotificationService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Subscribes to the same topic as inventory, in its own group "notification". Being slow here
 * builds lag in this group only; inventory keeps up independently.
 */
@Component
public class OrderPlacedListener {

    private static final Logger log = LoggerFactory.getLogger(OrderPlacedListener.class);

    private final NotificationService notificationService;
    private final ConsumptionStats stats;

    public OrderPlacedListener(NotificationService notificationService, ConsumptionStats stats) {
        this.notificationService = notificationService;
        this.stats = stats;
    }

    @KafkaListener(topics = Topics.ORDERS_PLACED, concurrency = "${app.consumer.concurrency}")
    public void onOrderPlaced(ConsumerRecord<String, OrderPlaced> record) {
        OrderPlaced order = record.value();
        notificationService.sendOrderConfirmation(order);
        stats.recordProcessed(
                record.topic(), record.partition(), record.key(), order.getOccurredAt());
        log.info(
                "NOTIFIED orderId={} key={} partition={} offset={}",
                order.getOrderId(),
                record.key(),
                record.partition(),
                record.offset());
    }
}
