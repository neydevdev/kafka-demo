package dev.kafkademo.payment.controller;

import dev.kafkademo.payment.dto.PaymentsSummaryResponse;
import dev.kafkademo.payment.service.PaymentService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/payments")
public class PaymentController {

    private final PaymentService paymentService;

    public PaymentController(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    @GetMapping("/summary")
    public PaymentsSummaryResponse summary() {
        return paymentService.summary();
    }
}
