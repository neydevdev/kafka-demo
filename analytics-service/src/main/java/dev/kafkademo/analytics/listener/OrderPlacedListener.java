package dev.kafkademo.analytics.listener;

import dev.kafkademo.analytics.model.OrderFact;
import dev.kafkademo.analytics.service.AnalyticsService;
import dev.kafkademo.events.Topics;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.kafka.ConsumptionStats;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Writes every OrderPlaced into the read model, remembering where in the log it came from. */
@Component
public class OrderPlacedListener {

    /** Listener container id, used by the replay service to stop and restart consumption. */
    public static final String LISTENER_ID = "analytics-orders";

    private static final Logger log = LoggerFactory.getLogger(OrderPlacedListener.class);

    private final AnalyticsService analyticsService;
    private final ConsumptionStats stats;

    public OrderPlacedListener(AnalyticsService analyticsService, ConsumptionStats stats) {
        this.analyticsService = analyticsService;
        this.stats = stats;
    }

    @KafkaListener(
            id = LISTENER_ID,
            idIsGroup = false,
            topics = Topics.ORDERS_PLACED,
            concurrency = "${app.consumer.concurrency}")
    public void onOrderPlaced(ConsumerRecord<String, OrderPlaced> record) {
        OrderPlaced order = record.value();
        boolean inserted =
                analyticsService.record(
                        new OrderFact(
                                order.getOrderId(),
                                order.getCustomerId(),
                                order.getTotalCents(),
                                order.getOccurredAt(),
                                record.partition(),
                                record.offset()));
        stats.recordProcessed(
                record.topic(), record.partition(), record.key(), order.getOccurredAt());
        log.debug(
                "STORED orderId={} partition={} offset={} inserted={}",
                order.getOrderId(),
                record.partition(),
                record.offset(),
                inserted);
    }
}
