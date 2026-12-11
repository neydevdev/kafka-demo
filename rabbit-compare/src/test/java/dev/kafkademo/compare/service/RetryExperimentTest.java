package dev.kafkademo.compare.service;

import static org.assertj.core.api.Assertions.assertThat;

import dev.kafkademo.compare.config.CompareNames;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;

class RetryExperimentTest {

    @Test
    void firstDeliveryIsAttemptOne() {
        assertThat(RetryExperiment.attempt(message(null))).isEqualTo(1);
    }

    @Test
    void eachRejectionFromTheMainQueueAddsAnAttempt() {
        List<Map<String, ?>> deaths =
                List.of(
                        Map.of(
                                "queue",
                                CompareNames.RETRY_WAIT_QUEUE,
                                "reason",
                                "expired",
                                "count",
                                2L),
                        Map.of(
                                "queue",
                                CompareNames.RETRY_MAIN_QUEUE,
                                "reason",
                                "rejected",
                                "count",
                                2L));

        assertThat(RetryExperiment.attempt(message(deaths))).isEqualTo(3);
    }

    @Test
    void deathsOnOtherQueuesDoNotCount() {
        List<Map<String, ?>> deaths =
                List.of(Map.of("queue", "elsewhere", "reason", "rejected", "count", 5L));

        assertThat(RetryExperiment.attempt(message(deaths))).isEqualTo(1);
    }

    private static Message message(List<Map<String, ?>> deaths) {
        MessageProperties properties = new MessageProperties();
        if (deaths != null) {
            properties.setHeader("x-death", deaths);
        }
        return new Message(new byte[0], properties);
    }
}
