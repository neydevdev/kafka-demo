package dev.kafkademo.streams.service;

import dev.kafkademo.events.avro.CountryStats;
import dev.kafkademo.streams.dto.CountryWindowResponse;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;

/** Reads the windows of every country between two instants from a window store. */
public final class CountryStatsReader {

    private CountryStatsReader() {}

    public static List<CountryWindowResponse> read(
            ReadOnlyWindowStore<String, CountryStats> store, Instant from, Instant to) {
        List<CountryWindowResponse> windows = new ArrayList<>();
        try (KeyValueIterator<Windowed<String>, CountryStats> iterator = store.fetchAll(from, to)) {
            while (iterator.hasNext()) {
                KeyValue<Windowed<String>, CountryStats> entry = iterator.next();
                windows.add(
                        new CountryWindowResponse(
                                entry.key.key(),
                                entry.key.window().startTime(),
                                entry.key.window().endTime(),
                                entry.value.getOrders(),
                                entry.value.getRevenueCents()));
            }
        }
        windows.sort(
                Comparator.comparing(CountryWindowResponse::windowStart)
                        .reversed()
                        .thenComparing(CountryWindowResponse::country));
        return windows;
    }
}
