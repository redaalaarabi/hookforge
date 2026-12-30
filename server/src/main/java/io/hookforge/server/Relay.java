package io.hookforge.server;

import java.util.List;
import java.util.function.Consumer;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Moves unprocessed outbox rows to per-endpoint deliveries. Rows are claimed with FOR UPDATE SKIP LOCKED
 * and marked processed in the same transaction, so a row that commits late is still found on a later run.
 * There is no "id > last seen" cursor.
 */
public final class Relay {
  private final JdbcClient jdbc;
  private final TransactionTemplate tx;

  private final Consumer<String> faultPoint;

  public Relay(JdbcClient jdbc, TransactionTemplate tx) {
    this(jdbc, tx, p -> {});
  }

  /** faultPoint is called with "after-fanout" after each delivery row; tests throw from it to force a rollback. */
  public Relay(JdbcClient jdbc, TransactionTemplate tx, Consumer<String> faultPoint) {
    this.jdbc = jdbc;
    this.tx = tx;
    this.faultPoint = faultPoint;
  }

  /** Returns the number of outbox rows fanned out. */
  public int runOnce(int batch) {
    // Idle polls must not take row locks.
    if (jdbc.sql("SELECT 1 FROM outbox WHERE processed_at IS NULL LIMIT 1").query(Integer.class).optional().isEmpty()) return 0;
    Integer n = tx.execute(status -> {
      // Lock every endpoint's counter row in id order before doing anything else. Locking them one event at a
      // time, in whatever order events need them, lets two relays wait on each other and deadlock.
      jdbc.sql("INSERT INTO sequence_counter (endpoint_id, lane) SELECT id, 'live' FROM endpoint ON CONFLICT DO NOTHING").update();
      jdbc.sql("SELECT endpoint_id FROM sequence_counter WHERE lane = 'live' ORDER BY endpoint_id FOR UPDATE").query(String.class).list();
      var rows = jdbc.sql("SELECT id, event_id, event_type, entity_id, entity_version, payload FROM outbox WHERE processed_at IS NULL ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED")
          .param(batch)
          .query((rs, i) -> new Object[] {rs.getLong(1), rs.getString(2), rs.getString(3), rs.getString(4), rs.getLong(5), rs.getString(6)})
          .list();
      for (Object[] r : rows) {
        String eventId = (String) r[1], type = (String) r[2], entityId = (String) r[3], data = (String) r[5];
        long version = (Long) r[4];
        // Filter first, then number: endpoints that do not subscribe never see a gap.
        // Endpoints are visited in id order so concurrent relays lock counter rows in the same order.
        List<String> targets = jdbc.sql("SELECT id FROM endpoint WHERE cardinality(event_types) = 0 OR ? = ANY (event_types) ORDER BY id")
            .param(type).query(String.class).list();
        for (String endpointId : targets) {
          long seq = jdbc.sql("""
              INSERT INTO sequence_counter (endpoint_id, lane, last_seq) VALUES (?, 'live', 1)
              ON CONFLICT (endpoint_id, lane) DO UPDATE SET last_seq = sequence_counter.last_seq + 1
              RETURNING last_seq
              """).param(endpointId).query(Long.class).single();
          String body = Envelope.event(type, eventId, "live", seq, entityId, version, data);
          jdbc.sql("""
              INSERT INTO delivery (event_id, endpoint_id, event_type, entity_id, entity_version, payload, seq)
              VALUES (?, ?, ?, ?, ?, ?, ?)
              """).params(eventId, endpointId, type, entityId, version, body, seq).update();
          faultPoint.accept("after-fanout");
        }
        jdbc.sql("UPDATE outbox SET processed_at = now() WHERE id = ?").param(r[0]).update();
      }
      return rows.size();
    });
    return n == null ? 0 : n;
  }
}
