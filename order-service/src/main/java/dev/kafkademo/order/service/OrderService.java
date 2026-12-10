package dev.kafkademo.order.service;

import dev.kafkademo.events.Topics;
import dev.kafkademo.events.avro.OrderPlaced;
import dev.kafkademo.order.dto.CreateOrderRequest;
import dev.kafkademo.order.dto.GenerateOrdersRequest;
import dev.kafkademo.order.dto.GenerateOrdersResponse;
import dev.kafkademo.order.dto.OrderAcceptedResponse;
import dev.kafkademo.order.dto.OrderItemRequest;
import dev.kafkademo.order.mapper.OrderEventMapper;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

/**
 * Turns order requests into OrderPlaced events. The service knows nothing about who consumes them:
 * that decoupling is the point of pub/sub.
 */
@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);
    private static final int GENERATED_SKUS = 5;
    private static final long GENERATED_PRICE_CENTS = 1_000;

    private final OrderEventPublisher publisher;
    private final OrderEventMapper mapper;
    private final Clock clock;

    public OrderService(OrderEventPublisher publisher, OrderEventMapper mapper, Clock clock) {
        this.publisher = publisher;
        this.mapper = mapper;
        this.clock = clock;
    }

    public OrderAcceptedResponse placeOrder(CreateOrderRequest request) {
        OrderPlaced event = newEvent(request);
        PublishedEvent published = publisher.publish(event);
        log.info(
                "PUBLISHED orderId={} key={} partition={} offset={}",
                event.getOrderId(),
                event.getCustomerId(),
                published.partition(),
                published.offset());
        return mapper.toResponse(event, published);
    }

    /** Sends all events first, then waits for every acknowledgement, so batching can kick in. */
    public GenerateOrdersResponse generateOrders(GenerateOrdersRequest request) {
        List<OrderPlaced> events = new ArrayList<>(request.count());
        List<CompletableFuture<SendResult<String, OrderPlaced>>> pending =
                new ArrayList<>(request.count());
        for (int i = 0; i < request.count(); i++) {
            OrderPlaced event = newEvent(generatedOrder(i, request.customers()));
            events.add(event);
            pending.add(publisher.publishAsync(event));
        }

        TreeMap<Integer, Long> perPartition = new TreeMap<>();
        for (int i = 0; i < pending.size(); i++) {
            PublishedEvent published =
                    publisher.awaitAck(pending.get(i), events.get(i).getEventId());
            perPartition.merge(published.partition(), 1L, Long::sum);
        }
        log.info("GENERATED count={} perPartition={}", request.count(), perPartition);
        return new GenerateOrdersResponse(request.count(), Topics.ORDERS_PLACED, perPartition);
    }

    private OrderPlaced newEvent(CreateOrderRequest request) {
        return mapper.toEvent(
                request, "ord-" + UUID.randomUUID(), UUID.randomUUID().toString(), clock.instant());
    }

    private static CreateOrderRequest generatedOrder(int index, int customers) {
        String customerId = "cust-" + (index % customers + 1);
        String sku = "SKU-" + (index % GENERATED_SKUS + 1);
        return new CreateOrderRequest(
                customerId, List.of(new OrderItemRequest(sku, 1, GENERATED_PRICE_CENTS)));
    }
}
