package dev.kafkademo.payment.listener;

import dev.kafkademo.events.Topics;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.events.avro.PaymentProcessed;
import dev.kafkademo.payment.service.PaymentService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Group "payment": every order is charged once, then a PaymentProcessed event is published. */
@Component
public class OrderPlacedListener {

    private static final Logger log = LoggerFactory.getLogger(OrderPlacedListener.class);

    private final PaymentService paymentService;

    public OrderPlacedListener(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    @KafkaListener(topics = Topics.ORDERS_PLACED, concurrency = "${app.consumer.concurrency}")
    public void onOrderPlaced(ConsumerRecord<String, OrderPlaced> record)
            throws InterruptedException {
        PaymentProcessed payment = paymentService.charge(record.value());
        log.info(
                "PAID orderId={} status={} amountCents={}",
                payment.getOrderId(),
                payment.getStatus(),
                payment.getAmountCents());
    }
}
