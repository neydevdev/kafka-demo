package dev.kafkademo.order.dto;

import java.util.SortedMap;

/** How many events went to each partition, showing how keys spread across partitions. */
public record GenerateOrdersResponse(
        int sent, String topic, SortedMap<Integer, Long> sentPerPartition) {}
