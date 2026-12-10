package dev.kafkademo.kafka;

import java.util.Collections;
import java.util.List;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * What one consumer instance owns and has processed, as returned by {@code GET
 * /api/v1/consumer/stats}. Partitions are written as {@code topic-partition}, for example {@code
 * orders.placed.v1-3}. Immutable: the collections are copied on the way in.
 */
public record ConsumptionSnapshot(
        String instanceId,
        String groupId,
        List<String> assignedPartitions,
        long processedTotal,
        SortedMap<String, Long> processedByPartition) {

    public ConsumptionSnapshot {
        assignedPartitions = List.copyOf(assignedPartitions);
        processedByPartition =
                Collections.unmodifiableSortedMap(new TreeMap<>(processedByPartition));
    }
}
