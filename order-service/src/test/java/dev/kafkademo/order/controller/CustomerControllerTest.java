package dev.kafkademo.order.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import dev.kafkademo.order.dto.CustomerPublishedResponse;
import dev.kafkademo.order.dto.SeedCustomersRequest;
import dev.kafkademo.order.dto.SeedCustomersResponse;
import dev.kafkademo.order.dto.UpdateCustomerRequest;
import dev.kafkademo.order.service.CustomerService;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(CustomerController.class)
class CustomerControllerTest {

    @Autowired private MockMvc mvc;
    @MockitoBean private CustomerService customerService;

    @Test
    void seedsCustomers() throws Exception {
        when(customerService.seed(any(SeedCustomersRequest.class)))
                .thenReturn(
                        new SeedCustomersResponse(
                                10, "customers.v1", new TreeMap<>(Map.of("BR", 2L))));

        mvc.perform(
                        post("/api/v1/customers/seed")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content("{\"count\": 10}"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.published").value(10))
                .andExpect(jsonPath("$.perCountry.BR").value(2));
    }

    @Test
    void rejectsTooManyCustomers() throws Exception {
        mvc.perform(
                        post("/api/v1/customers/seed")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content("{\"count\": 5000}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.fieldErrors.count").exists());
    }

    @Test
    void updatesACustomer() throws Exception {
        when(customerService.update(eq("cust-1"), any(UpdateCustomerRequest.class)))
                .thenReturn(new CustomerPublishedResponse("cust-1", "Ana", "PT", "GOLD", 3, 12));

        mvc.perform(
                        put("/api/v1/customers/cust-1")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(
                                        "{\"name\": \"Ana\", \"country\": \"PT\", \"tier\": \"GOLD\"}"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.country").value("PT"))
                .andExpect(jsonPath("$.offset").value(12));
    }

    @Test
    void rejectsAnInvalidCountry() throws Exception {
        mvc.perform(
                        put("/api/v1/customers/cust-1")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(
                                        "{\"name\": \"Ana\", \"country\": \"Portugal\", \"tier\": \"GOLD\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.fieldErrors.country").exists());
    }
}
