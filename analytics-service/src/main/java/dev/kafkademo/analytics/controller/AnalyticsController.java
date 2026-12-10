package dev.kafkademo.analytics.controller;

import dev.kafkademo.analytics.dto.CustomerTotalResponse;
import dev.kafkademo.analytics.dto.ReplayRequest;
import dev.kafkademo.analytics.dto.ReplayResponse;
import dev.kafkademo.analytics.dto.SummaryResponse;
import dev.kafkademo.analytics.service.AnalyticsService;
import dev.kafkademo.analytics.service.ReplayService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import java.util.List;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1")
public class AnalyticsController {

    private final AnalyticsService analyticsService;
    private final ReplayService replayService;

    public AnalyticsController(AnalyticsService analyticsService, ReplayService replayService) {
        this.analyticsService = analyticsService;
        this.replayService = replayService;
    }

    @GetMapping("/analytics/summary")
    public SummaryResponse summary() {
        return analyticsService.summary();
    }

    @GetMapping("/analytics/customers")
    public List<CustomerTotalResponse> topCustomers(
            @RequestParam(defaultValue = "10")
                    @Min(value = 1, message = "limit must be at least 1")
                    @Max(value = 100, message = "limit must be at most 100")
                    int limit) {
        return analyticsService.topCustomers(limit);
    }

    /** Rewinds group "analytics" and rebuilds the read model from the retained events. */
    @PostMapping("/replay")
    public ResponseEntity<ReplayResponse> replay(@Valid @RequestBody ReplayRequest request) {
        return ResponseEntity.ok(replayService.replay(request));
    }
}
