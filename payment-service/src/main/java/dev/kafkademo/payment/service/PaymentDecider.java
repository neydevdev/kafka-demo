package dev.kafkademo.payment.service;

import dev.kafkademo.events.avro.PaymentStatus;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Approves or declines an order. The answer depends only on the orderId, so a redelivered order
 * gets the same answer as the first time: retries and replays cannot flip a payment.
 */
@Component
public final class PaymentDecider {

    private static final int PERCENT = 100;

    private final int declinePercent;

    public PaymentDecider(@Value("${app.payment.decline-percent}") int declinePercent) {
        if (declinePercent < 0 || declinePercent > PERCENT) {
            throw new IllegalArgumentException("decline-percent must be between 0 and 100");
        }
        this.declinePercent = declinePercent;
    }

    public PaymentStatus decide(String orderId) {
        return Math.floorMod(orderId.hashCode(), PERCENT) < declinePercent
                ? PaymentStatus.DECLINED
                : PaymentStatus.APPROVED;
    }
}
