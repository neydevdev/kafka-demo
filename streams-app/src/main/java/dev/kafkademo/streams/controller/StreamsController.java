package dev.kafkademo.streams.controller;

import dev.kafkademo.streams.dto.CountryStatsResponse;
import dev.kafkademo.streams.dto.TopologyResponse;
import dev.kafkademo.streams.service.StreamsQueryService;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/streams")
public class StreamsController {

    private final StreamsQueryService queryService;

    public StreamsController(StreamsQueryService queryService) {
        this.queryService = queryService;
    }

    /** Approved orders and revenue per country per minute, over the last {@code minutes}. */
    @GetMapping("/country-stats")
    public CountryStatsResponse countryStats(
            @RequestParam(defaultValue = "10")
                    @Min(value = 1, message = "minutes must be at least 1")
                    @Max(value = 1440, message = "minutes must be at most 1440")
                    int minutes) {
        return queryService.recentCountryStats(minutes);
    }

    @GetMapping("/topology")
    public TopologyResponse topology() {
        return queryService.topology();
    }
}
