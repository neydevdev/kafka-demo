package dev.kafkademo.payment.controller;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import dev.kafkademo.payment.dto.PaymentsSummaryResponse;
import dev.kafkademo.payment.service.PaymentService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(PaymentController.class)
class PaymentControllerTest {

    @Autowired private MockMvc mvc;
    @MockitoBean private PaymentService paymentService;

    @Test
    void returnsTheSummary() throws Exception {
        when(paymentService.summary()).thenReturn(new PaymentsSummaryResponse(9, 1));

        mvc.perform(get("/api/v1/payments/summary"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.approved").value(9))
                .andExpect(jsonPath("$.declined").value(1));
    }
}
