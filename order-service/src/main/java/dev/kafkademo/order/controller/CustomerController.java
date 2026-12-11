package dev.kafkademo.order.controller;

import dev.kafkademo.order.dto.CustomerPublishedResponse;
import dev.kafkademo.order.dto.SeedCustomersRequest;
import dev.kafkademo.order.dto.SeedCustomersResponse;
import dev.kafkademo.order.dto.UpdateCustomerRequest;
import dev.kafkademo.order.service.CustomerService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Customer reference data for the Kafka Streams join. order-service plays the customer system. */
@RestController
@RequestMapping("/api/v1/customers")
public class CustomerController {

    private final CustomerService customerService;

    public CustomerController(CustomerService customerService) {
        this.customerService = customerService;
    }

    @PostMapping("/seed")
    public ResponseEntity<SeedCustomersResponse> seed(
            @Valid @RequestBody SeedCustomersRequest request) {
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(customerService.seed(request));
    }

    @PutMapping("/{customerId}")
    public ResponseEntity<CustomerPublishedResponse> update(
            @PathVariable String customerId, @Valid @RequestBody UpdateCustomerRequest request) {
        return ResponseEntity.status(HttpStatus.ACCEPTED)
                .body(customerService.update(customerId, request));
    }
}
