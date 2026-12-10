package dev.kafkademo.order.controller;

import dev.kafkademo.order.dto.CreateOrderRequest;
import dev.kafkademo.order.dto.GenerateOrdersRequest;
import dev.kafkademo.order.dto.GenerateOrdersResponse;
import dev.kafkademo.order.dto.OrderAcceptedResponse;
import dev.kafkademo.order.service.OrderService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Thin controller: validates input and delegates. 202 because consumers act later. */
@RestController
@RequestMapping("/api/v1/orders")
public class OrderController {

    private final OrderService orderService;

    public OrderController(OrderService orderService) {
        this.orderService = orderService;
    }

    @PostMapping
    public ResponseEntity<OrderAcceptedResponse> placeOrder(
            @Valid @RequestBody CreateOrderRequest request) {
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(orderService.placeOrder(request));
    }

    @PostMapping("/generate")
    public ResponseEntity<GenerateOrdersResponse> generateOrders(
            @Valid @RequestBody GenerateOrdersRequest request) {
        return ResponseEntity.status(HttpStatus.ACCEPTED)
                .body(orderService.generateOrders(request));
    }
}
