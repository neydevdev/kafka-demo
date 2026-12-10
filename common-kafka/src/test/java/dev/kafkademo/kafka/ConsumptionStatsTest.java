package dev.kafkademo.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.List;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

class ConsumptionStatsTest {

    private final ConsumptionStats stats = new ConsumptionStats("instance-a", "inventory");

    @Test
    void countsProcessedRecordsPerPartition() {
        stats.recordProcessed("orders.placed.v1", 0);
        stats.recordProcessed("orders.placed.v1", 0);
        stats.recordProcessed("orders.placed.v1", 3);

        ConsumptionSnapshot snapshot = stats.snapshot();

        assertThat(snapshot.processedTotal()).isEqualTo(3);
        assertThat(snapshot.processedByPartition())
                .containsEntry("orders.placed.v1-0", 2L)
                .containsEntry("orders.placed.v1-3", 1L);
    }

    @Test
    void tracksAssignedPartitionsAcrossRebalances() {
        stats.partitionsAssigned(List.of(partition(0), partition(1), partition(2)));
        stats.partitionsRevoked(List.of(partition(1)));

        assertThat(stats.snapshot().assignedPartitions())
                .containsExactly("orders.placed.v1-0", "orders.placed.v1-2");
    }

    @Test
    void eventsInOrderPerKeyAreNotFlagged() {
        Instant t0 = Instant.parse("2026-12-10T12:00:00Z");
        stats.recordProcessed("orders.placed.v1", 1, "cust-1", t0);
        stats.recordProcessed("orders.placed.v1", 1, "cust-1", t0);
        stats.recordProcessed("orders.placed.v1", 1, "cust-1", t0.plusSeconds(1));
        stats.recordProcessed("orders.placed.v1", 2, "cust-2", t0.minusSeconds(60));

        assertThat(stats.snapshot().outOfOrderEvents()).isZero();
        assertThat(stats.snapshot().processedTotal()).isEqualTo(4);
    }

    @Test
    void olderEventForAKeyIsCountedAsOutOfOrder() {
        Instant t0 = Instant.parse("2026-12-10T12:00:00Z");
        stats.recordProcessed("orders.placed.v1", 1, "cust-1", t0.plusSeconds(5));
        stats.recordProcessed("orders.placed.v1", 1, "cust-1", t0);
        stats.recordProcessed("orders.placed.v1", 1, "cust-1", t0.plusSeconds(2));

        assertThat(stats.snapshot().outOfOrderEvents()).isEqualTo(2);
    }

    @Test
    void snapshotCarriesIdentity() {
        ConsumptionSnapshot snapshot = stats.snapshot();

        assertThat(snapshot.instanceId()).isEqualTo("instance-a");
        assertThat(snapshot.groupId()).isEqualTo("inventory");
        assertThat(snapshot.processedTotal()).isZero();
    }

    @Test
    void rebalanceTrackerUpdatesStats() {
        RebalanceTracker tracker = new RebalanceTracker(stats);

        tracker.onPartitionsAssigned(null, List.of(partition(4), partition(5)));
        tracker.onPartitionsRevokedAfterCommit(null, List.of(partition(4)));
        tracker.onPartitionsLost(null, List.of(partition(5)));
        tracker.onPartitionsAssigned(null, List.of(partition(1)));

        assertThat(stats.snapshot().assignedPartitions()).containsExactly("orders.placed.v1-1");
    }

    @Test
    void controllerReturnsSnapshot() {
        stats.recordProcessed("orders.placed.v1", 2);

        ConsumptionSnapshot body = new ConsumerStatsController(stats).stats();

        assertThat(body.processedTotal()).isEqualTo(1);
    }

    private static TopicPartition partition(int number) {
        return new TopicPartition("orders.placed.v1", number);
    }
}
