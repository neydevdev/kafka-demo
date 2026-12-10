package dev.kafkademo.inventory.listener;

import dev.kafkademo.events.Topics;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.inventory.exception.InvalidOrderException;
import dev.kafkademo.inventory.service.InventoryService;
import dev.kafkademo.inventory.service.ReserveOutcome;
import dev.kafkademo.kafka.ConsumptionStats;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

/**
 * Subscribes to OrderPlaced in group "inventory". Knows nothing about the producer.
 *
 * <p>A failed event does not block its partition. It is forwarded to a retry topic
 * (orders.placed.v1-retry-0, -1, -2, waiting 1 s, 10 s and 60 s) while the main topic keeps
 * flowing. After the last retry, or at once for an error retrying cannot fix, it lands in
 * orders.placed.v1-dlt with headers that say where it came from and why it failed.
 */
@Component
public class OrderPlacedListener {

    private static final Logger log = LoggerFactory.getLogger(OrderPlacedListener.class);

    private final InventoryService inventoryService;
    private final ConsumptionStats stats;

    public OrderPlacedListener(InventoryService inventoryService, ConsumptionStats stats) {
        this.inventoryService = inventoryService;
        this.stats = stats;
    }

    @RetryableTopic(
            attempts = "${app.retry.attempts}",
            backOff =
                    @BackOff(
                            delayString = "${app.retry.initial-delay-ms}",
                            multiplierString = "${app.retry.multiplier}",
                            maxDelayString = "${app.retry.max-delay-ms}"),
            numPartitions = "6",
            replicationFactor = "-1",
            exclude = InvalidOrderException.class,
            // orders.placed.v1-retry-0, -1, -2 rather than names that carry the delay.
            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
            // A record the DLT handler cannot read is logged and skipped, not sent back to the
            // DLT, which would loop forever on a malformed payload.
            dltStrategy = DltStrategy.FAIL_ON_ERROR)
    @KafkaListener(topics = Topics.ORDERS_PLACED, concurrency = "${app.consumer.concurrency}")
    public void onOrderPlaced(ConsumerRecord<String, OrderPlaced> record) {
        OrderPlaced order = record.value();
        ReserveOutcome outcome = inventoryService.reserve(order);
        if (Topics.ORDERS_PLACED.equals(record.topic())) {
            stats.recordProcessed(
                    record.topic(), record.partition(), record.key(), order.getOccurredAt());
        }
        log.info(
                "{} orderId={} key={} topic={} partition={} offset={}",
                outcome == ReserveOutcome.RESERVED ? "RECEIVED" : "DUPLICATE",
                order.getOrderId(),
                record.key(),
                record.topic(),
                record.partition(),
                record.offset());
    }

    @DltHandler
    public void onDeadLetter(
            ConsumerRecord<String, OrderPlaced> record,
            @Header(name = KafkaHeaders.EXCEPTION_MESSAGE, required = false) String reason) {
        inventoryService.recordDeadLetter();
        log.warn(
                "DEAD-LETTERED key={} partition={} offset={} reason={}",
                record.key(),
                record.partition(),
                record.offset(),
                reason);
    }
}
