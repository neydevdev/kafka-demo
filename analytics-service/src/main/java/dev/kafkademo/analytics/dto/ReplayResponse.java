package dev.kafkademo.analytics.dto;

import java.util.Collections;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * What a replay did: rows removed from the read model and the offset each partition restarts at.
 */
public record ReplayResponse(
        String groupId,
        ReplayFrom from,
        long rowsDeleted,
        SortedMap<Integer, Long> restartOffsets) {

    public ReplayResponse {
        restartOffsets = Collections.unmodifiableSortedMap(new TreeMap<>(restartOffsets));
    }
}
