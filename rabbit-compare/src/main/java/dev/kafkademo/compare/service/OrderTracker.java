package dev.kafkademo.compare.service;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * Records the order in which messages of each key were processed. A message whose sequence number
 * is lower than one already processed for the same key counts as out of order. Shared by the
 * consumer threads of one run, so every method is synchronized.
 */
final class OrderTracker {

    private final Map<String, Integer> highestSeenByKey = new HashMap<>();
    private final Set<String> keysAffected = new HashSet<>();
    private final Set<String> consumers = new HashSet<>();
    private int outOfOrder;
    private int processed;

    synchronized void processed(String key, int sequence, String consumer) {
        processed++;
        consumers.add(consumer);
        Integer highest = highestSeenByKey.get(key);
        if (highest != null && sequence < highest) {
            outOfOrder++;
            keysAffected.add(key);
        } else {
            highestSeenByKey.put(key, sequence);
        }
    }

    synchronized int outOfOrder() {
        return outOfOrder;
    }

    synchronized int keysAffected() {
        return keysAffected.size();
    }

    synchronized int activeConsumers() {
        return consumers.size();
    }

    synchronized int processed() {
        return processed;
    }
}
