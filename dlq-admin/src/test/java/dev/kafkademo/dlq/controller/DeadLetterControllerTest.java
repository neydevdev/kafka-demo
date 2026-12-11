package dev.kafkademo.dlq.controller;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import dev.kafkademo.dlq.exception.ReplayFailedException;
import dev.kafkademo.dlq.service.DeadLetterService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(DeadLetterController.class)
class DeadLetterControllerTest {

    @Autowired private MockMvc mvc;
    @MockitoBean private DeadLetterService service;

    @Test
    void unacknowledgedReplayIs503() throws Exception {
        when(service.replay(1, 2))
                .thenThrow(new ReplayFailedException("no ack", new IllegalStateException()));

        mvc.perform(post("/api/v1/dead-letters/1/2/replay"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.errorCode").value("REPLAY_FAILED"));
    }

    @Test
    void unknownStatusIsRejected() throws Exception {
        mvc.perform(get("/api/v1/dead-letters").param("status", "LOST"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILURE"));
    }

    @Test
    void unexpectedErrorsAreHidden() throws Exception {
        when(service.get(0, 0)).thenThrow(new IllegalStateException("boom"));

        mvc.perform(get("/api/v1/dead-letters/0/0"))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.errorCode").value("INTERNAL_ERROR"))
                .andExpect(jsonPath("$.detail").value("An unexpected error occurred"));
    }
}
