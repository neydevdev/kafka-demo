package dev.kafkademo.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

class RebalanceTrackerTest {

    private final ConsumptionStats stats = new ConsumptionStats("instance-1", "group-1");

    @Test
    void tracksEveryTopicByDefault() {
        RebalanceTracker tracker = new RebalanceTracker(stats);

        tracker.onPartitionsAssigned(null, List.of(tp("a", 0), tp("b", 1)));
        tracker.onPartitionsRevokedAfterCommit(null, List.of(tp("a", 0)));

        assertThat(stats.snapshot().assignedPartitions()).containsExactly("b-1");
    }

    @Test
    void ignoresTopicsOutsideTheFilter() {
        RebalanceTracker tracker = new RebalanceTracker(stats, "main"::equals);

        tracker.onPartitionsAssigned(null, List.of(tp("main", 0), tp("main-retry-0", 0)));
        tracker.onPartitionsAssigned(null, List.of(tp("main-retry-1", 3)));
        tracker.onPartitionsRevokedAfterCommit(null, List.of(tp("main-retry-0", 0)));
        assertThat(stats.snapshot().assignedPartitions()).containsExactly("main-0");

        tracker.onPartitionsLost(null, List.of(tp("main", 0)));
        tracker.onPartitionsLost(null, List.of(tp("main-retry-1", 3)));
        assertThat(stats.snapshot().assignedPartitions()).isEmpty();
    }

    private static TopicPartition tp(String topic, int partition) {
        return new TopicPartition(topic, partition);
    }
}
