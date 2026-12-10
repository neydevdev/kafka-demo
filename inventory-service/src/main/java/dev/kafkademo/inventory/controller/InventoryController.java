package dev.kafkademo.inventory.controller;

import dev.kafkademo.inventory.dto.ReservationsResponse;
import dev.kafkademo.inventory.service.InventoryService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/inventory")
public class InventoryController {

    private final InventoryService inventoryService;

    public InventoryController(InventoryService inventoryService) {
        this.inventoryService = inventoryService;
    }

    @GetMapping("/reservations")
    public ReservationsResponse reservations() {
        return inventoryService.reservations();
    }
}
