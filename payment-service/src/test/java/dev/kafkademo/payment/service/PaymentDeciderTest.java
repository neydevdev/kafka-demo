package dev.kafkademo.payment.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.kafkademo.events.avro.PaymentStatus;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class PaymentDeciderTest {

    @Test
    void sameOrderAlwaysGetsTheSameAnswer() {
        PaymentDecider decider = new PaymentDecider(50);

        assertThat(decider.decide("ord-42")).isEqualTo(decider.decide("ord-42"));
    }

    @Test
    void declinesRoughlyTheConfiguredShare() {
        PaymentDecider decider = new PaymentDecider(10);

        long declined =
                IntStream.range(0, 10_000)
                        .mapToObj(i -> decider.decide("ord-" + i))
                        .filter(status -> status == PaymentStatus.DECLINED)
                        .count();

        assertThat(declined).isBetween(800L, 1_200L);
    }

    @Test
    void zeroAndHundredAreAbsolute() {
        assertThat(new PaymentDecider(0).decide("ord-1")).isEqualTo(PaymentStatus.APPROVED);
        assertThat(new PaymentDecider(100).decide("ord-1")).isEqualTo(PaymentStatus.DECLINED);
    }

    @Test
    void rejectsAPercentageOutOfRange() {
        assertThatThrownBy(() -> new PaymentDecider(101))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new PaymentDecider(-1))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
