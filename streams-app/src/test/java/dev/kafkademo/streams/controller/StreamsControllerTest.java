package dev.kafkademo.streams.controller;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import dev.kafkademo.streams.dto.CountryStatsResponse;
import dev.kafkademo.streams.dto.CountryWindowResponse;
import dev.kafkademo.streams.dto.TopologyResponse;
import dev.kafkademo.streams.exception.StoreNotReadyException;
import dev.kafkademo.streams.service.StreamsQueryService;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(StreamsController.class)
class StreamsControllerTest {

    private static final Instant NOW = Instant.parse("2026-12-11T12:10:00Z");

    @Autowired private MockMvc mvc;
    @MockitoBean private StreamsQueryService queryService;

    @Test
    void returnsCountryWindows() throws Exception {
        when(queryService.recentCountryStats(5))
                .thenReturn(
                        new CountryStatsResponse(
                                NOW.minusSeconds(300),
                                NOW,
                                1,
                                List.of(
                                        new CountryWindowResponse(
                                                "BR", NOW.minusSeconds(60), NOW, 3, 3_000))));

        mvc.perform(get("/api/v1/streams/country-stats").param("minutes", "5"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.windowCount").value(1))
                .andExpect(jsonPath("$.windows[0].country").value("BR"))
                .andExpect(jsonPath("$.windows[0].revenueCents").value(3000));
    }

    @Test
    void storeNotReadyIs503() throws Exception {
        when(queryService.recentCountryStats(10))
                .thenThrow(new StoreNotReadyException("REBALANCING"));

        mvc.perform(get("/api/v1/streams/country-stats"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.errorCode").value("STORE_NOT_READY"));
    }

    @Test
    void minutesOutOfRangeIs400() throws Exception {
        mvc.perform(get("/api/v1/streams/country-stats").param("minutes", "0"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILURE"));
        mvc.perform(get("/api/v1/streams/country-stats").param("minutes", "abc"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void returnsTheTopology() throws Exception {
        when(queryService.topology())
                .thenReturn(new TopologyResponse("RUNNING", "Topologies: Sub-topology: 0"));

        mvc.perform(get("/api/v1/streams/topology"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.state").value("RUNNING"));
    }

    @Test
    void hidesUnexpectedErrors() throws Exception {
        when(queryService.topology()).thenThrow(new IllegalStateException("boom"));

        mvc.perform(get("/api/v1/streams/topology"))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.errorCode").value("INTERNAL_ERROR"));
    }
}
