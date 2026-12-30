package io.hookforge.server;

import java.util.List;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Puts finished or dead deliveries back in the queue. Same webhook-id and sequence; the timestamp is fresh on send. */
public final class Replay {
  private final JdbcClient jdbc;

  public Replay(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  /** Sequence numbers that redeliver() would re-queue. Nothing is changed. */
  public List<Long> preview(String endpointId, long from, long to) {
    return jdbc.sql("SELECT seq FROM delivery WHERE endpoint_id = ? AND seq BETWEEN ? AND ? AND status IN ('done', 'dead') ORDER BY seq")
        .params(endpointId, from, to).query(Long.class).list();
  }

  public List<Long> redeliver(String endpointId, long from, long to) {
    return jdbc.sql("""
        UPDATE delivery SET status = 'ready', lane = 'replay', attempts = 0, next_attempt_at = now(), locked_until = NULL
        WHERE endpoint_id = ? AND seq BETWEEN ? AND ? AND status IN ('done', 'dead')
        RETURNING seq
        """).params(endpointId, from, to).query(Long.class).list();
  }
}
