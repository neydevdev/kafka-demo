package dev.kafkademo.payment.service;

import dev.kafkademo.events.Topics;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.events.avro.PaymentProcessed;
import dev.kafkademo.events.avro.PaymentStatus;
import dev.kafkademo.payment.dto.PaymentsSummaryResponse;
import java.time.Clock;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.LongAdder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/** Charges an order and publishes the result, keyed by customerId like the order itself. */
@Service
public class PaymentService {

    private static final Duration ACK_TIMEOUT = Duration.ofSeconds(10);

    private final KafkaTemplate<String, PaymentProcessed> kafkaTemplate;
    private final PaymentDecider decider;
    private final Clock clock;
    private final Duration delay;
    private final LongAdder approved = new LongAdder();
    private final LongAdder declined = new LongAdder();

    public PaymentService(
            KafkaTemplate<String, PaymentProcessed> kafkaTemplate,
            PaymentDecider decider,
            Clock clock,
            @Value("${app.payment.delay}") Duration delay) {
        this.kafkaTemplate = kafkaTemplate;
        this.decider = decider;
        this.clock = clock;
        this.delay = delay;
    }

    public PaymentProcessed charge(OrderPlaced order) throws InterruptedException {
        Thread.sleep(delay);
        PaymentStatus status = decider.decide(order.getOrderId());
        PaymentProcessed payment =
                PaymentProcessed.newBuilder()
                        .setEventId(UUID.randomUUID().toString())
                        .setOccurredAt(clock.instant())
                        .setTraceId(order.getTraceId())
                        .setPaymentId("pay-" + order.getOrderId())
                        .setOrderId(order.getOrderId())
                        .setCustomerId(order.getCustomerId())
                        .setAmountCents(order.getTotalCents())
                        .setStatus(status)
                        .build();
        try {
            kafkaTemplate
                    .send(Topics.PAYMENTS_PROCESSED, payment.getCustomerId(), payment)
                    .get(ACK_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException(
                    "Payment for " + order.getOrderId() + " was not acknowledged", e);
        }
        (status == PaymentStatus.APPROVED ? approved : declined).increment();
        return payment;
    }

    public PaymentsSummaryResponse summary() {
        return new PaymentsSummaryResponse(approved.sum(), declined.sum());
    }
}
