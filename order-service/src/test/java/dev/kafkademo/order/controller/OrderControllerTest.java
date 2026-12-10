package dev.kafkademo.order.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import dev.kafkademo.order.dto.CreateOrderRequest;
import dev.kafkademo.order.dto.GenerateOrdersRequest;
import dev.kafkademo.order.dto.GenerateOrdersResponse;
import dev.kafkademo.order.dto.OrderAcceptedResponse;
import dev.kafkademo.order.exception.EventPublishException;
import dev.kafkademo.order.service.OrderService;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(OrderController.class)
class OrderControllerTest {

    private static final String VALID_ORDER =
            """
            {"customerId": "cust-1", "items": [{"sku": "SKU-1", "quantity": 2, "unitPriceCents": 500}]}
            """;

    @Autowired private MockMvc mockMvc;

    @MockitoBean private OrderService orderService;

    @Test
    void acceptedOrderReturnsWhereTheEventLanded() throws Exception {
        when(orderService.placeOrder(any(CreateOrderRequest.class)))
                .thenReturn(
                        new OrderAcceptedResponse(
                                "ord-1", "evt-1", "cust-1", "orders.placed.v1", 3, 42));

        mockMvc.perform(
                        post("/api/v1/orders")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(VALID_ORDER))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.orderId").value("ord-1"))
                .andExpect(jsonPath("$.partition").value(3))
                .andExpect(jsonPath("$.offset").value(42));
    }

    @Test
    void invalidOrderIsRejectedWithFieldErrors() throws Exception {
        mockMvc.perform(
                        post("/api/v1/orders")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(
                                        """
                                        {"customerId": " ", "items": [{"sku": "SKU-1", "quantity": 0, "unitPriceCents": 500}]}
                                        """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILURE"))
                .andExpect(jsonPath("$.fieldErrors.customerId").exists())
                .andExpect(jsonPath("$['fieldErrors']['items[0].quantity']").exists());
    }

    @Test
    void malformedBodyIsRejected() throws Exception {
        mockMvc.perform(
                        post("/api/v1/orders")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content("{not json"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("MALFORMED_BODY"));
    }

    @Test
    void unacknowledgedEventReturns503() throws Exception {
        when(orderService.placeOrder(any(CreateOrderRequest.class)))
                .thenThrow(new EventPublishException("no ack", new IllegalStateException()));

        mockMvc.perform(
                        post("/api/v1/orders")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(VALID_ORDER))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.errorCode").value("EVENT_PUBLISH_FAILED"));
    }

    @Test
    void unexpectedFailureReturns500WithoutInternals() throws Exception {
        when(orderService.placeOrder(any(CreateOrderRequest.class)))
                .thenThrow(new IllegalStateException("secret detail"));

        mockMvc.perform(
                        post("/api/v1/orders")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(VALID_ORDER))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.errorCode").value("INTERNAL_ERROR"))
                .andExpect(jsonPath("$.detail").value("An unexpected error occurred"));
    }

    @Test
    void generateReturnsPerPartitionCounts() throws Exception {
        TreeMap<Integer, Long> perPartition = new TreeMap<>();
        perPartition.put(0, 4L);
        perPartition.put(5, 6L);
        when(orderService.generateOrders(any(GenerateOrdersRequest.class)))
                .thenReturn(new GenerateOrdersResponse(10, "orders.placed.v1", perPartition));

        mockMvc.perform(
                        post("/api/v1/orders/generate")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content("{\"count\": 10, \"customers\": 3}"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.sent").value(10))
                .andExpect(jsonPath("$.sentPerPartition.5").value(6));
    }

    @Test
    void generateRejectsOutOfRangeCounts() throws Exception {
        mockMvc.perform(
                        post("/api/v1/orders/generate")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content("{\"count\": 0, \"customers\": 3}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.fieldErrors.count").exists());
    }
}
