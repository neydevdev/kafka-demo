package dev.kafkademo.compare.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import dev.kafkademo.compare.dto.OrderingComparison;
import dev.kafkademo.compare.dto.OrderingRequest;
import dev.kafkademo.compare.dto.OrderingSide;
import dev.kafkademo.compare.dto.PubSubComparison;
import dev.kafkademo.compare.dto.PubSubRequest;
import dev.kafkademo.compare.dto.PubSubSide;
import dev.kafkademo.compare.dto.ReplayComparison;
import dev.kafkademo.compare.dto.ReplayRequest;
import dev.kafkademo.compare.dto.ReplaySide;
import dev.kafkademo.compare.dto.RetryComparison;
import dev.kafkademo.compare.dto.RetryRequest;
import dev.kafkademo.compare.exception.ExperimentTimeoutException;
import dev.kafkademo.compare.service.OrderingExperiment;
import dev.kafkademo.compare.service.PubSubExperiment;
import dev.kafkademo.compare.service.ReplayExperiment;
import dev.kafkademo.compare.service.RetryExperiment;
import java.time.Duration;
import java.util.List;
import org.apache.kafka.common.KafkaException;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.AmqpConnectException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(CompareController.class)
class CompareControllerTest {

    @Autowired private MockMvc mvc;

    @MockitoBean private PubSubExperiment pubSub;
    @MockitoBean private OrderingExperiment ordering;
    @MockitoBean private ReplayExperiment replay;
    @MockitoBean private RetryExperiment retry;

    @Test
    void pubSubReturnsBothSides() throws Exception {
        when(pubSub.run(new PubSubRequest(10, 2)))
                .thenReturn(
                        new PubSubComparison(
                                new PubSubSide("topic", 10, List.of(10, 10), 10, 5),
                                new PubSubSide("fanout", 10, List.of(10, 10), 0, 7),
                                "t"));

        mvc.perform(json("/api/v1/compare/pubsub", "{\"messages\":10,\"subscribers\":2}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.kafka.lateSubscriberReceived").value(10))
                .andExpect(jsonPath("$.rabbitmq.lateSubscriberReceived").value(0));
    }

    @Test
    void orderingReturnsThreeSides() throws Exception {
        OrderingSide side = new OrderingSide("m", 20, 4, 4, 0, 0, 10);
        when(ordering.run(new OrderingRequest(2, 10, 4)))
                .thenReturn(
                        new OrderingComparison(
                                side, new OrderingSide("c", 20, 4, 4, 7, 2, 12), side, "t"));

        mvc.perform(
                        json(
                                "/api/v1/compare/ordering",
                                "{\"keys\":2,\"messagesPerKey\":10,\"consumers\":4}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.rabbitmqCompeting.outOfOrder").value(7));
    }

    @Test
    void replayReturnsThreeSides() throws Exception {
        when(replay.run(new ReplayRequest(5)))
                .thenReturn(
                        new ReplayComparison(
                                new ReplaySide("k", 5, 5, 5),
                                new ReplaySide("c", 5, 5, 0),
                                new ReplaySide("s", 5, 5, 5),
                                "t"));

        mvc.perform(json("/api/v1/compare/replay", "{\"messages\":5}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.rabbitmqClassic.secondRead").value(0));
    }

    @Test
    void retryReturnsTheAttempts() throws Exception {
        when(retry.run(new RetryRequest(3)))
                .thenReturn(
                        new RetryComparison(
                                3, 1000, List.of(1L, 1001L, 2002L), true, 2003, "k", "t"));

        mvc.perform(json("/api/v1/compare/retry", "{\"maxAttempts\":3}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.attemptsAtMs.length()").value(3))
                .andExpect(jsonPath("$.parked").value(true));
    }

    @Test
    void outOfRangeValuesAreRejected() throws Exception {
        mvc.perform(json("/api/v1/compare/pubsub", "{\"messages\":0,\"subscribers\":9}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILURE"))
                .andExpect(jsonPath("$.fieldErrors.messages").value("messages must be at least 1"))
                .andExpect(
                        jsonPath("$.fieldErrors.subscribers")
                                .value("subscribers must be at most 5"));
    }

    @Test
    void malformedJsonIsRejected() throws Exception {
        mvc.perform(json("/api/v1/compare/replay", "{"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILURE"));
    }

    @Test
    void aSlowSideBecomesGatewayTimeout() throws Exception {
        when(replay.run(any()))
                .thenThrow(
                        new ExperimentTimeoutException(
                                "RabbitMQ stream", 3, 5, Duration.ofSeconds(30)));

        mvc.perform(json("/api/v1/compare/replay", "{\"messages\":5}"))
                .andExpect(status().isGatewayTimeout())
                .andExpect(jsonPath("$.errorCode").value("EXPERIMENT_TIMEOUT"))
                .andExpect(
                        jsonPath("$.detail")
                                .value("RabbitMQ stream: received 3 of 5 messages within 30 s"));
    }

    @Test
    void anUnreachableRabbitMqBecomesServiceUnavailable() throws Exception {
        when(retry.run(any())).thenThrow(new AmqpConnectException(new java.io.IOException("down")));

        mvc.perform(json("/api/v1/compare/retry", "{\"maxAttempts\":3}"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.errorCode").value("BROKER_UNAVAILABLE"));
    }

    @Test
    void anUnreachableKafkaBecomesServiceUnavailable() throws Exception {
        when(replay.run(any())).thenThrow(new KafkaException("down"));

        mvc.perform(json("/api/v1/compare/replay", "{\"messages\":5}"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.errorCode").value("BROKER_UNAVAILABLE"));
    }

    @Test
    void anythingElseBecomesInternalError() throws Exception {
        when(pubSub.run(any())).thenThrow(new IllegalStateException("boom"));

        mvc.perform(json("/api/v1/compare/pubsub", "{\"messages\":1,\"subscribers\":1}"))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.errorCode").value("INTERNAL_ERROR"));
    }

    private static org.springframework.test.web.servlet.RequestBuilder json(
            String path, String body) {
        return post(path).contentType(MediaType.APPLICATION_JSON).content(body);
    }
}
