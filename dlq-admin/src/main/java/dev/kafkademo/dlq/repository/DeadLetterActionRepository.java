package dev.kafkademo.dlq.repository;

import dev.kafkademo.dlq.dto.DeadLetterStatus;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class DeadLetterActionRepository {

    private final JdbcClient jdbc;

    public DeadLetterActionRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Records the action unless one exists. Returns false if the record was already handled. */
    public boolean claim(int partition, long offset, DeadLetterStatus action) {
        return jdbc.sql(
                                """
                                INSERT INTO dlq.actions (dlt_partition, dlt_offset, action)
                                VALUES (:partition, :offset, :action)
                                ON CONFLICT (dlt_partition, dlt_offset) DO NOTHING
                                """)
                        .param("partition", partition)
                        .param("offset", offset)
                        .param("action", action.name())
                        .update()
                == 1;
    }

    public void recordTarget(
            int partition, long offset, String topic, int targetPartition, long targetOffset) {
        jdbc.sql(
                        """
                        UPDATE dlq.actions
                           SET target_topic = :topic,
                               target_partition = :targetPartition,
                               target_offset = :targetOffset
                         WHERE dlt_partition = :partition AND dlt_offset = :offset
                        """)
                .param("topic", topic)
                .param("targetPartition", targetPartition)
                .param("targetOffset", targetOffset)
                .param("partition", partition)
                .param("offset", offset)
                .update();
    }

    public Optional<DeadLetterStatus> status(int partition, long offset) {
        return jdbc.sql(
                        "SELECT action FROM dlq.actions WHERE dlt_partition = :partition AND"
                                + " dlt_offset = :offset")
                .param("partition", partition)
                .param("offset", offset)
                .query((rs, row) -> DeadLetterStatus.valueOf(rs.getString("action")))
                .optional();
    }

    /** Status of every handled record, keyed by {@link #key(int, long)}. */
    public Map<String, DeadLetterStatus> statuses() {
        Map<String, DeadLetterStatus> statuses = new HashMap<>();
        jdbc.sql("SELECT dlt_partition, dlt_offset, action FROM dlq.actions")
                .query(
                        (rs, row) ->
                                statuses.put(
                                        key(rs.getInt("dlt_partition"), rs.getLong("dlt_offset")),
                                        DeadLetterStatus.valueOf(rs.getString("action"))))
                .list();
        return statuses;
    }

    public static String key(int partition, long offset) {
        return partition + "@" + offset;
    }
}
