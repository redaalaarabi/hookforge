package io.hookforge.server;

import org.springframework.jdbc.core.simple.JdbcClient;

/** Reads an endpoint's highest assigned live sequence number. */
final class Sequences {
  private Sequences() {}

  /**
   * hint is a value known to have been assigned, or 0. It bounds the index range: without it the planner may read
   * every superseded counter row, which cannot be removed while an old snapshot is open. A hint above the current
   * value (the database was restored from a backup) is ignored.
   */
  static long highest(JdbcClient jdbc, String endpointId, long hint) {
    var found = jdbc.sql("SELECT last_seq FROM sequence_counter WHERE endpoint_id = ? AND lane = 'live' AND last_seq >= ? ORDER BY last_seq DESC LIMIT 1")
        .params(endpointId, hint).query(Long.class).optional();
    if (found.isPresent()) return found.get();
    return hint > 0 ? highest(jdbc, endpointId, 0) : 0;
  }
}
