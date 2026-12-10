package dev.kafkademo.analytics.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.kafkademo.analytics.exception.ReplayFailedException;
import java.time.Duration;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.errors.GroupNotEmptyException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnknownMemberIdException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.Test;

/** How admin-call failures surface, without a broker. */
class ReplayServiceErrorsTest {

    @Test
    void completedCallReturnsItsValue() {
        assertThat(ReplayService.await(KafkaFuture.completedFuture(7), "x", Duration.ofSeconds(1)))
                .isEqualTo(7);
    }

    @Test
    void failedCallKeepsTheBrokerError() {
        KafkaFutureImpl<Void> failed = new KafkaFutureImpl<>();
        failed.completeExceptionally(new GroupNotEmptyException("members still there"));

        assertThatThrownBy(() -> ReplayService.await(failed, "reset", Duration.ofSeconds(1)))
                .isInstanceOf(ReplayFailedException.class)
                .hasMessage("Could not reset")
                .hasCauseInstanceOf(GroupNotEmptyException.class);
    }

    @Test
    void slowCallTimesOut() {
        assertThatThrownBy(
                        () ->
                                ReplayService.await(
                                        new KafkaFutureImpl<Void>(), "list", Duration.ofMillis(10)))
                .isInstanceOf(ReplayFailedException.class)
                .hasMessageStartingWith("Timed out");
    }

    @Test
    void interruptedCallRestoresTheFlag() {
        Thread.currentThread().interrupt();

        assertThatThrownBy(
                        () ->
                                ReplayService.await(
                                        new KafkaFutureImpl<Void>(), "list", Duration.ofSeconds(5)))
                .isInstanceOf(ReplayFailedException.class)
                .hasMessageStartingWith("Interrupted");
        assertThat(Thread.interrupted()).isTrue();
    }

    @Test
    void interruptedPauseIsReported() {
        Thread.currentThread().interrupt();

        assertThatThrownBy(() -> ReplayService.pause(Duration.ofSeconds(5)))
                .isInstanceOf(ReplayFailedException.class);
        assertThat(Thread.interrupted()).isTrue();
    }

    @Test
    void onlyMembershipErrorsAreRetried() {
        assertThat(ReplayService.groupStillActive(new GroupNotEmptyException("x"))).isTrue();
        assertThat(ReplayService.groupStillActive(new UnknownMemberIdException("x"))).isTrue();
        assertThat(ReplayService.groupStillActive(new TopicAuthorizationException("x"))).isFalse();
    }
}
