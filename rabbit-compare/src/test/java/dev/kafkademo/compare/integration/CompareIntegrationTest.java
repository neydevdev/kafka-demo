package dev.kafkademo.compare.integration;

import static org.assertj.core.api.Assertions.assertThat;

import dev.kafkademo.compare.config.CompareNames;
import dev.kafkademo.compare.dto.OrderingComparison;
import dev.kafkademo.compare.dto.OrderingRequest;
import dev.kafkademo.compare.dto.PubSubComparison;
import dev.kafkademo.compare.dto.PubSubRequest;
import dev.kafkademo.compare.dto.ReplayComparison;
import dev.kafkademo.compare.dto.ReplayRequest;
import dev.kafkademo.compare.dto.RetryComparison;
import dev.kafkademo.compare.dto.RetryRequest;
import dev.kafkademo.compare.service.OrderingExperiment;
import dev.kafkademo.compare.service.PubSubExperiment;
import dev.kafkademo.compare.service.ReplayExperiment;
import dev.kafkademo.compare.service.RetryExperiment;
import dev.kafkademo.testsupport.KafkaTestInfrastructure;
import dev.kafkademo.testsupport.RabbitTestInfrastructure;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/** Every experiment against a real Kafka broker and a real RabbitMQ broker. */
@SpringBootTest(properties = {"COMPARE_QUIET_PERIOD=500ms", "COMPARE_RETRY_DELAY=300ms"})
class CompareIntegrationTest {

    @Autowired private PubSubExperiment pubSub;
    @Autowired private OrderingExperiment ordering;
    @Autowired private ReplayExperiment replay;
    @Autowired private RetryExperiment retry;

    @DynamicPropertySource
    static void brokers(DynamicPropertyRegistry registry) {
        KafkaTestInfrastructure.registerProperties(registry);
        RabbitTestInfrastructure.registerProperties(registry);
    }

    @BeforeAll
    static void createTopics() {
        KafkaTestInfrastructure.createTopic(CompareNames.KAFKA_PUBSUB_TOPIC, 3);
        KafkaTestInfrastructure.createTopic(CompareNames.KAFKA_ORDERING_TOPIC, 4);
        KafkaTestInfrastructure.createTopic(CompareNames.KAFKA_REPLAY_TOPIC, 3);
    }

    @Test
    void everySubscriberGetsEveryMessageButOnlyKafkaServesALateSubscriber() {
        PubSubComparison result = pubSub.run(new PubSubRequest(50, 3));

        assertThat(result.kafka().receivedPerSubscriber()).containsExactly(50, 50, 50);
        assertThat(result.rabbitmq().receivedPerSubscriber()).containsExactly(50, 50, 50);
        assertThat(result.kafka().lateSubscriberReceived()).isEqualTo(50);
        assertThat(result.rabbitmq().lateSubscriberReceived()).isZero();
    }

    @Test
    void onlyCompetingConsumersBreakPerKeyOrder() {
        OrderingComparison result = ordering.run(new OrderingRequest(10, 50, 6));

        assertThat(result.kafka().outOfOrder()).isZero();
        assertThat(result.kafka().activeConsumers()).isEqualTo(4);
        assertThat(result.rabbitmqCompeting().outOfOrder()).isPositive();
        assertThat(result.rabbitmqCompeting().activeConsumers()).isEqualTo(6);
        assertThat(result.rabbitmqSingleActive().outOfOrder()).isZero();
        assertThat(result.rabbitmqSingleActive().activeConsumers()).isEqualTo(1);
    }

    @Test
    void onlyTheClassicQueueCannotBeReadTwice() {
        ReplayComparison result = replay.run(new ReplayRequest(100));

        assertThat(result.kafka().firstRead()).isEqualTo(100);
        assertThat(result.kafka().secondRead()).isEqualTo(100);
        assertThat(result.rabbitmqClassic().firstRead()).isEqualTo(100);
        assertThat(result.rabbitmqClassic().secondRead()).isZero();
        assertThat(result.rabbitmqStream().firstRead()).isEqualTo(100);
        assertThat(result.rabbitmqStream().secondRead()).isEqualTo(100);
    }

    @Test
    void aFailingMessageIsRetriedAfterTheTtlAndThenParked() {
        RetryComparison result = retry.run(new RetryRequest(3));

        assertThat(result.parked()).isTrue();
        assertThat(result.attemptsAtMs()).hasSize(3);
        long gap = result.attemptsAtMs().get(1) - result.attemptsAtMs().get(0);
        assertThat(gap).isGreaterThanOrEqualTo(250);
    }
}
