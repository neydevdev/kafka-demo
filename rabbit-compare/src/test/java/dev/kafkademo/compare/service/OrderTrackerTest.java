package dev.kafkademo.compare.service;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class OrderTrackerTest {

    @Test
    void countsMessagesProcessedAfterALaterOneOfTheSameKey() {
        OrderTracker tracker = new OrderTracker();
        tracker.processed("a", 0, "c1");
        tracker.processed("a", 2, "c2");
        tracker.processed("a", 1, "c1");
        tracker.processed("b", 0, "c2");
        tracker.processed("b", 1, "c2");

        assertThat(tracker.outOfOrder()).isEqualTo(1);
        assertThat(tracker.keysAffected()).isEqualTo(1);
        assertThat(tracker.activeConsumers()).isEqualTo(2);
        assertThat(tracker.processed()).isEqualTo(5);
    }
}
