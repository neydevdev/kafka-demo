package dev.kafkademo.notification.service;

import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.notification.dto.NotificationsResponse;
import java.time.Duration;
import java.util.concurrent.atomic.LongAdder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/** Pretends to email an order confirmation. The delay stands in for a slow mail provider. */
@Service
public class NotificationService {

    private final Duration delay;
    private final LongAdder sent = new LongAdder();

    public NotificationService(@Value("${notification.delay}") Duration delay) {
        this.delay = delay;
    }

    public void sendOrderConfirmation(OrderPlaced order) {
        try {
            Thread.sleep(delay);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(
                    "Interrupted while notifying for " + order.getOrderId(), e);
        }
        sent.increment();
    }

    public NotificationsResponse stats() {
        return new NotificationsResponse(sent.sum(), delay.toMillis());
    }
}
