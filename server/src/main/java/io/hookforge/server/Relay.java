package io.hookforge.server;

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

  public Relay(JdbcClient jdbc, TransactionTemplate tx) {
    this.jdbc = jdbc;
    this.tx = tx;
  }

  /** Returns the number of outbox rows fanned out. */
  public int runOnce(int batch) {
    Integer n = tx.execute(status -> {
      var rows = jdbc.sql("SELECT id, event_id, event_type, entity_id, entity_version, payload FROM outbox WHERE processed_at IS NULL ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED")
          .param(batch)
          .query((rs, i) -> new Object[] {rs.getLong(1), rs.getString(2), rs.getString(3), rs.getString(4), rs.getLong(5), rs.getString(6)})
          .list();
      for (Object[] r : rows) {
        jdbc.sql("""
            INSERT INTO delivery (event_id, endpoint_id, event_type, entity_id, entity_version, payload)
            SELECT ?, e.id, ?, ?, ?, ? FROM endpoint e
            WHERE cardinality(e.event_types) = 0 OR ? = ANY (e.event_types)
            """)
            .params(r[1], r[2], r[3], r[4], r[5], r[2])
            .update();
        jdbc.sql("UPDATE outbox SET processed_at = now() WHERE id = ?").param(r[0]).update();
      }
      return rows.size();
    });
    return n == null ? 0 : n;
  }
}
