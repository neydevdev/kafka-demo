package dev.kafkademo.analytics.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import dev.kafkademo.analytics.dto.CustomerTotalResponse;
import dev.kafkademo.analytics.dto.ReplayFrom;
import dev.kafkademo.analytics.dto.ReplayRequest;
import dev.kafkademo.analytics.dto.ReplayResponse;
import dev.kafkademo.analytics.dto.SummaryResponse;
import dev.kafkademo.analytics.exception.InvalidReplayRequestException;
import dev.kafkademo.analytics.exception.ReplayFailedException;
import dev.kafkademo.analytics.service.AnalyticsService;
import dev.kafkademo.analytics.service.ReplayService;
import dev.kafkademo.kafka.ConsumptionStats;
import java.util.List;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(AnalyticsController.class)
class AnalyticsControllerTest {

    @Autowired private MockMvc mockMvc;

    @MockitoBean private AnalyticsService analyticsService;
    @MockitoBean private ReplayService replayService;

    /** Needed by ConsumerStatsController, which the application class imports. */
    @MockitoBean private ConsumptionStats consumptionStats;

    @Test
    void summaryReturnsTotals() throws Exception {
        when(analyticsService.summary()).thenReturn(new SummaryResponse(10, 4, 12_500));

        mockMvc.perform(get("/api/v1/analytics/summary"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.orders").value(10))
                .andExpect(jsonPath("$.revenueCents").value(12_500));
    }

    @Test
    void topCustomersReturnsList() throws Exception {
        when(analyticsService.topCustomers(3))
                .thenReturn(List.of(new CustomerTotalResponse("cust-1", 2, 900)));

        mockMvc.perform(get("/api/v1/analytics/customers").param("limit", "3"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].customerId").value("cust-1"));
    }

    @Test
    void topCustomersRejectsOutOfRangeLimit() throws Exception {
        mockMvc.perform(get("/api/v1/analytics/customers").param("limit", "0"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILURE"));
    }

    @Test
    void replayReturnsRestartOffsets() throws Exception {
        TreeMap<Integer, Long> offsets = new TreeMap<>();
        offsets.put(0, 0L);
        offsets.put(1, 0L);
        when(replayService.replay(any(ReplayRequest.class)))
                .thenReturn(new ReplayResponse("analytics", ReplayFrom.BEGINNING, 20, offsets));

        mockMvc.perform(
                        post("/api/v1/replay")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content("{\"from\": \"BEGINNING\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.rowsDeleted").value(20))
                .andExpect(jsonPath("$.restartOffsets.1").value(0));
    }

    @Test
    void replayWithoutFromIsRejected() throws Exception {
        mockMvc.perform(
                        post("/api/v1/replay")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content("{}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.fieldErrors.from").exists());
    }

    @Test
    void replayWithUnknownFromIsRejected() throws Exception {
        mockMvc.perform(
                        post("/api/v1/replay")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content("{\"from\": \"YESTERDAY\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("MALFORMED_BODY"));
    }

    @Test
    void invalidReplayRequestIs400() throws Exception {
        when(replayService.replay(any(ReplayRequest.class)))
                .thenThrow(new InvalidReplayRequestException("timestamp is required"));

        mockMvc.perform(
                        post("/api/v1/replay")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content("{\"from\": \"TIMESTAMP\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("INVALID_REPLAY_REQUEST"));
    }

    @Test
    void failedReplayIs503() throws Exception {
        when(replayService.replay(any(ReplayRequest.class)))
                .thenThrow(new ReplayFailedException("boom", new IllegalStateException()));

        mockMvc.perform(
                        post("/api/v1/replay")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content("{\"from\": \"BEGINNING\"}"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.errorCode").value("REPLAY_FAILED"));
    }

    @Test
    void unexpectedErrorIs500() throws Exception {
        when(analyticsService.summary()).thenThrow(new IllegalStateException("db down"));

        mockMvc.perform(get("/api/v1/analytics/summary"))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.errorCode").value("INTERNAL_ERROR"));
    }
}
