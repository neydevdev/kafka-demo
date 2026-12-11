package dev.kafkademo.order.dto;

import java.util.Collections;
import java.util.SortedMap;
import java.util.TreeMap;

public record SeedCustomersResponse(
        int published, String topic, SortedMap<String, Long> perCountry) {

    public SeedCustomersResponse {
        perCountry = Collections.unmodifiableSortedMap(new TreeMap<>(perCountry));
    }
}
