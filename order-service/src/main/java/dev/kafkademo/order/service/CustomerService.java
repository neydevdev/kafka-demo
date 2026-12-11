package dev.kafkademo.order.service;

import dev.kafkademo.events.Topics;
import dev.kafkademo.events.avro.Customer;
import dev.kafkademo.events.avro.CustomerTier;
import dev.kafkademo.order.dto.CustomerPublishedResponse;
import dev.kafkademo.order.dto.SeedCustomersRequest;
import dev.kafkademo.order.dto.SeedCustomersResponse;
import dev.kafkademo.order.dto.UpdateCustomerRequest;
import dev.kafkademo.order.exception.EventPublishException;
import java.time.Duration;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

/**
 * Publishes customer state to the compacted topic {@value Topics#CUSTOMERS}. Each record is the
 * full latest state for its key; compaction eventually keeps only the newest one, so the topic
 * works as a table that Kafka Streams reads as a KTable.
 */
@Service
public class CustomerService {

    private static final Logger log = LoggerFactory.getLogger(CustomerService.class);
    private static final Duration ACK_TIMEOUT = Duration.ofSeconds(10);
    static final List<String> COUNTRIES = List.of("BR", "US", "DE", "PT", "JP");
    private static final int GOLD_EVERY = 5;

    private final KafkaTemplate<String, Customer> kafkaTemplate;

    public CustomerService(KafkaTemplate<String, Customer> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /** cust-N lives in COUNTRIES[(N-1) % 5]; every 5th customer is GOLD. Same input, same data. */
    public SeedCustomersResponse seed(SeedCustomersRequest request) {
        TreeMap<String, Long> perCountry = new TreeMap<>();
        for (int n = 1; n <= request.count(); n++) {
            Customer customer =
                    Customer.newBuilder()
                            .setCustomerId("cust-" + n)
                            .setName("Customer " + n)
                            .setCountry(COUNTRIES.get((n - 1) % COUNTRIES.size()))
                            .setTier(
                                    n % GOLD_EVERY == 0 ? CustomerTier.GOLD : CustomerTier.STANDARD)
                            .build();
            publish(customer);
            perCountry.merge(customer.getCountry(), 1L, Long::sum);
        }
        log.info("SEEDED customers={} perCountry={}", request.count(), perCountry);
        return new SeedCustomersResponse(request.count(), Topics.CUSTOMERS, perCountry);
    }

    public CustomerPublishedResponse update(String customerId, UpdateCustomerRequest request) {
        Customer customer =
                Customer.newBuilder()
                        .setCustomerId(customerId)
                        .setName(request.name())
                        .setCountry(request.country())
                        .setTier(request.tier())
                        .build();
        PublishedEvent published = publish(customer);
        log.info(
                "CUSTOMER-UPDATED customerId={} country={} partition={} offset={}",
                customerId,
                request.country(),
                published.partition(),
                published.offset());
        return new CustomerPublishedResponse(
                customerId,
                customer.getName(),
                customer.getCountry(),
                customer.getTier().name(),
                published.partition(),
                published.offset());
    }

    private PublishedEvent publish(Customer customer) {
        try {
            SendResult<String, Customer> result =
                    kafkaTemplate
                            .send(Topics.CUSTOMERS, customer.getCustomerId(), customer)
                            .get(ACK_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            return new PublishedEvent(
                    result.getRecordMetadata().topic(),
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
        } catch (ExecutionException | TimeoutException e) {
            throw new EventPublishException(
                    "Customer " + customer.getCustomerId() + " was not acknowledged", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new EventPublishException(
                    "Interrupted while publishing customer " + customer.getCustomerId(), e);
        }
    }
}
