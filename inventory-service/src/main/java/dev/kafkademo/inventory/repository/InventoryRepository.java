package dev.kafkademo.inventory.repository;

import java.util.SortedMap;
import java.util.TreeMap;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class InventoryRepository {

    private final JdbcClient jdbc;

    public InventoryRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Returns false if this eventId was processed before: the caller must skip it. */
    public boolean markProcessed(String eventId, String orderId) {
        return jdbc.sql(
                                """
                                INSERT INTO inventory.processed_events (event_id, order_id)
                                VALUES (:eventId, :orderId)
                                ON CONFLICT (event_id) DO NOTHING
                                """)
                        .param("eventId", eventId)
                        .param("orderId", orderId)
                        .update()
                == 1;
    }

    public void addUnits(String sku, long units) {
        jdbc.sql(
                        """
                        INSERT INTO inventory.reservations (sku, units) VALUES (:sku, :units)
                        ON CONFLICT (sku) DO UPDATE
                            SET units = inventory.reservations.units + EXCLUDED.units
                        """)
                .param("sku", sku)
                .param("units", units)
                .update();
    }

    public long processedEvents() {
        return jdbc.sql("SELECT COUNT(*) FROM inventory.processed_events")
                .query(Long.class)
                .single();
    }

    public SortedMap<String, Long> unitsBySku() {
        TreeMap<String, Long> units = new TreeMap<>();
        jdbc.sql("SELECT sku, units FROM inventory.reservations")
                .query((rs, row) -> units.put(rs.getString("sku"), rs.getLong("units")))
                .list();
        return units;
    }
}
