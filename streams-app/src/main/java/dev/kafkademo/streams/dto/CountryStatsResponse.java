package dev.kafkademo.streams.dto;

import java.time.Instant;
import java.util.List;

/**
 * Read straight from the Kafka Streams state store of this instance: no database, no topic read.
 * Newest window first.
 */
public record CountryStatsResponse(
        Instant from, Instant to, int windowCount, List<CountryWindowResponse> windows) {

    public CountryStatsResponse {
        windows = List.copyOf(windows);
    }
}
