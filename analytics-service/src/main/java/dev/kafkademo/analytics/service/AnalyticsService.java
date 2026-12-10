package dev.kafkademo.analytics.service;

import dev.kafkademo.analytics.dto.CustomerTotalResponse;
import dev.kafkademo.analytics.dto.SummaryResponse;
import dev.kafkademo.analytics.model.OrderFact;
import dev.kafkademo.analytics.repository.OrderFactRepository;
import java.util.List;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class AnalyticsService {

    private final OrderFactRepository repository;

    public AnalyticsService(OrderFactRepository repository) {
        this.repository = repository;
    }

    @Transactional
    public boolean record(OrderFact fact) {
        return repository.insertIfAbsent(fact);
    }

    @Transactional(readOnly = true)
    public SummaryResponse summary() {
        return repository.summary();
    }

    @Transactional(readOnly = true)
    public List<CustomerTotalResponse> topCustomers(int limit) {
        return repository.topCustomers(limit);
    }
}
