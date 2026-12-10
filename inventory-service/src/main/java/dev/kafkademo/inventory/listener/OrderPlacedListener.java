package dev.kafkademo.inventory.listener;

import dev.kafkademo.events.Topics;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.inventory.service.InventoryService;
import dev.kafkademo.kafka.ConsumptionStats;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Subscribes to OrderPlaced in group "inventory". Knows nothing about the producer. */
@Component
public class OrderPlacedListener {

    private static final Logger log = LoggerFactory.getLogger(OrderPlacedListener.class);

    private final InventoryService inventoryService;
    private final ConsumptionStats stats;

    public OrderPlacedListener(InventoryService inventoryService, ConsumptionStats stats) {
        this.inventoryService = inventoryService;
        this.stats = stats;
    }

    @KafkaListener(topics = Topics.ORDERS_PLACED, concurrency = "${app.consumer.concurrency}")
    public void onOrderPlaced(ConsumerRecord<String, OrderPlaced> record) {
        OrderPlaced order = record.value();
        inventoryService.reserve(order);
        stats.recordProcessed(
                record.topic(), record.partition(), record.key(), order.getOccurredAt());
        log.info(
                "RECEIVED orderId={} key={} partition={} offset={}",
                order.getOrderId(),
                record.key(),
                record.partition(),
                record.offset());
    }
}
