package dev.kafkademo.analytics.repository;

import dev.kafkademo.analytics.dto.CustomerTotalResponse;
import dev.kafkademo.analytics.dto.SummaryResponse;
import dev.kafkademo.analytics.model.OrderFact;
import java.sql.Timestamp;
import java.util.List;
import java.util.Map;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * Plain SQL through JdbcClient: the upsert and the offset-based delete are one statement each,
 * which is clearer here than mapping them through JPA.
 */
@Repository
public class OrderFactRepository {

    private final JdbcClient jdbc;

    public OrderFactRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Returns false when the order is already there: processing an event twice changes nothing. */
    public boolean insertIfAbsent(OrderFact fact) {
        int inserted =
                jdbc.sql(
                                """
                                INSERT INTO analytics.orders
                                    (order_id, customer_id, total_cents, occurred_at,
                                     source_partition, source_offset)
                                VALUES (:orderId, :customerId, :totalCents, :occurredAt,
                                        :partition, :offset)
                                ON CONFLICT (order_id) DO NOTHING
                                """)
                        .param("orderId", fact.orderId())
                        .param("customerId", fact.customerId())
                        .param("totalCents", fact.totalCents())
                        .param("occurredAt", Timestamp.from(fact.occurredAt()))
                        .param("partition", fact.sourcePartition())
                        .param("offset", fact.sourceOffset())
                        .update();
        return inserted == 1;
    }

    public long deleteAll() {
        return jdbc.sql("DELETE FROM analytics.orders").update();
    }

    /** Deletes the rows that came from each partition at or after the given offset. */
    public long deleteFromOffsets(Map<Integer, Long> fromOffsetByPartition) {
        long deleted = 0;
        for (Map.Entry<Integer, Long> entry : fromOffsetByPartition.entrySet()) {
            deleted +=
                    jdbc.sql(
                                    """
                                    DELETE FROM analytics.orders
                                    WHERE source_partition = :partition
                                      AND source_offset >= :offset
                                    """)
                            .param("partition", entry.getKey())
                            .param("offset", entry.getValue())
                            .update();
        }
        return deleted;
    }

    public SummaryResponse summary() {
        return jdbc.sql(
                        """
                        SELECT COUNT(*) AS orders,
                               COUNT(DISTINCT customer_id) AS customers,
                               COALESCE(SUM(total_cents), 0) AS revenue_cents
                        FROM analytics.orders
                        """)
                .query(
                        (rs, row) ->
                                new SummaryResponse(
                                        rs.getLong("orders"),
                                        rs.getLong("customers"),
                                        rs.getLong("revenue_cents")))
                .single();
    }

    public List<CustomerTotalResponse> topCustomers(int limit) {
        return jdbc.sql(
                        """
                        SELECT customer_id, COUNT(*) AS orders, SUM(total_cents) AS total_cents
                        FROM analytics.orders
                        GROUP BY customer_id
                        ORDER BY total_cents DESC, customer_id
                        LIMIT :limit
                        """)
                .param("limit", limit)
                .query(
                        (rs, row) ->
                                new CustomerTotalResponse(
                                        rs.getString("customer_id"),
                                        rs.getLong("orders"),
                                        rs.getLong("total_cents")))
                .list();
    }
}
