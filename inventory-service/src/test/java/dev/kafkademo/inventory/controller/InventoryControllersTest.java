package dev.kafkademo.inventory.controller;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import dev.kafkademo.inventory.dto.ReservationsResponse;
import dev.kafkademo.inventory.failure.FailureMode;
import dev.kafkademo.inventory.failure.FailureSimulator;
import dev.kafkademo.inventory.service.InventoryService;
import dev.kafkademo.kafka.ConsumptionStats;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest({InventoryController.class, FailureModeController.class})
class InventoryControllersTest {

    @Autowired private MockMvc mvc;
    @MockitoBean private InventoryService inventoryService;
    @MockitoBean private FailureSimulator failureSimulator;
    @MockitoBean private ConsumptionStats stats;

    @Test
    void returnsReservations() throws Exception {
        when(inventoryService.reservations())
                .thenReturn(new ReservationsResponse(3, 1, 2, new TreeMap<>(Map.of("SKU-1", 4L))));

        mvc.perform(get("/api/v1/inventory/reservations"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.ordersReserved").value(3))
                .andExpect(jsonPath("$.duplicatesSkipped").value(1))
                .andExpect(jsonPath("$.deadLettered").value(2))
                .andExpect(jsonPath("$.unitsBySku.SKU-1").value(4));
    }

    @Test
    void showsTheFailureMode() throws Exception {
        when(failureSimulator.mode()).thenReturn(FailureMode.OFF);

        mvc.perform(get("/api/v1/demo/failure-mode"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.mode").value("OFF"));
    }

    @Test
    void changesTheFailureMode() throws Exception {
        when(failureSimulator.mode()).thenReturn(FailureMode.TRANSIENT);

        mvc.perform(
                        put("/api/v1/demo/failure-mode")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content("{\"mode\":\"TRANSIENT\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.mode").value("TRANSIENT"));
        verify(failureSimulator).setMode(FailureMode.TRANSIENT);
    }

    @Test
    void rejectsAMissingMode() throws Exception {
        mvc.perform(
                        put("/api/v1/demo/failure-mode")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content("{}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILURE"))
                .andExpect(jsonPath("$.fieldErrors.mode").exists());
    }

    @Test
    void rejectsAnUnknownMode() throws Exception {
        mvc.perform(
                        put("/api/v1/demo/failure-mode")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content("{\"mode\":\"SOMETIMES\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("MALFORMED_BODY"));
    }

    @Test
    void hidesUnexpectedErrors() throws Exception {
        when(inventoryService.reservations()).thenThrow(new IllegalStateException("boom"));

        mvc.perform(get("/api/v1/inventory/reservations"))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.errorCode").value("INTERNAL_ERROR"));
    }
}
