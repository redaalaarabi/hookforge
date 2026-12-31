package io.hookforge.server;

import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/** Read models for the operator dashboard. */
public final class Dashboard {
  private final JdbcClient jdbc;

  public Dashboard(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  public ArrayNode endpoints() {
    ArrayNode out = Envelope.JSON.createArrayNode();
    jdbc.sql("""
        SELECT e.id, e.url, e.ordering, e.max_concurrency, e.consecutive_failures, e.circuit_open_until,
               CASE WHEN e.circuit_open_until IS NULL THEN 'closed' WHEN e.circuit_open_until > now() THEN 'open' ELSE 'half-open' END AS circuit,
               COALESCE(c.last_seq, 0) AS highest_seq,
               (SELECT count(*) FROM delivery d WHERE d.endpoint_id = e.id AND d.status = 'ready') AS ready,
               (SELECT count(*) FROM delivery d WHERE d.endpoint_id = e.id AND d.status = 'ready' AND d.locked_until > now()) AS in_flight,
               (SELECT count(*) FROM delivery d WHERE d.endpoint_id = e.id AND d.status = 'dead') AS dead,
               (SELECT count(*) FROM delivery d WHERE d.endpoint_id = e.id AND d.status = 'done') AS done
        FROM endpoint e LEFT JOIN sequence_counter c ON c.endpoint_id = e.id AND c.lane = 'live'
        ORDER BY e.id
        """).query((rs, i) -> {
          ObjectNode n = Envelope.JSON.createObjectNode();
          n.put("id", rs.getString("id"));
          n.put("url", rs.getString("url"));
          n.put("ordering", rs.getString("ordering"));
          n.put("max_concurrency", rs.getInt("max_concurrency"));
          n.put("consecutive_failures", rs.getInt("consecutive_failures"));
          n.put("circuit", rs.getString("circuit"));
          n.put("highest_seq", rs.getLong("highest_seq"));
          n.put("ready", rs.getLong("ready"));
          n.put("in_flight", rs.getLong("in_flight"));
          n.put("dead", rs.getLong("dead"));
          n.put("done", rs.getLong("done"));
          return n;
        }).list().forEach(out::add);
    return out;
  }

  /** Open gaps: runs of consecutive sequence numbers that are pending or dead, and the last 60 minutes of outcomes. */
  public ObjectNode timeline(String endpointId) {
    ObjectNode out = Envelope.JSON.createObjectNode();
    out.put("highest_seq", jdbc.sql("SELECT COALESCE(max(last_seq), 0) FROM sequence_counter WHERE endpoint_id = ? AND lane = 'live'").param(endpointId).query(Long.class).single());
    ArrayNode open = out.putArray("open");
    jdbc.sql("""
        SELECT status, min(seq) AS from_seq, max(seq) AS to_seq, min(created_at) AS since
        FROM (SELECT seq, status, created_at, seq - row_number() OVER (PARTITION BY status ORDER BY seq) AS grp
              FROM (SELECT seq, status, created_at FROM delivery WHERE endpoint_id = :ep AND status = 'ready'
                    UNION ALL
                    SELECT seq, status, created_at FROM delivery WHERE endpoint_id = :ep AND status = 'dead') open) t
        GROUP BY status, grp ORDER BY min(seq)
        """).param("ep", endpointId).query((rs, i) -> {
          ObjectNode n = Envelope.JSON.createObjectNode();
          n.put("status", rs.getString("status").equals("ready") ? "pending" : "dead");
          n.put("from", rs.getLong("from_seq"));
          n.put("to", rs.getLong("to_seq"));
          n.put("since", rs.getTimestamp("since").toInstant().toString());
          return n;
        }).list().forEach(open::add);
    ArrayNode buckets = out.putArray("minutes");
    jdbc.sql("""
        SELECT date_trunc('minute', attempted_at) AS minute,
               count(*) FILTER (WHERE status_code BETWEEN 200 AND 299) AS ok,
               count(*) FILTER (WHERE status_code IS NULL OR status_code NOT BETWEEN 200 AND 299) AS failed
        FROM attempt WHERE endpoint_id = ? AND attempted_at > now() - interval '60 minutes'
        GROUP BY 1 ORDER BY 1
        """).param(endpointId).query((rs, i) -> {
          ObjectNode n = Envelope.JSON.createObjectNode();
          n.put("minute", rs.getTimestamp("minute").toInstant().toString());
          n.put("ok", rs.getLong("ok"));
          n.put("failed", rs.getLong("failed"));
          return n;
        }).list().forEach(buckets::add);
    return out;
  }

  public ArrayNode deadLetters(String endpointId) {
    ArrayNode out = Envelope.JSON.createArrayNode();
    jdbc.sql("""
        SELECT d.seq, d.event_id, d.event_type, d.entity_id, d.entity_version, d.attempts, d.created_at,
               a.status_code, a.error
        FROM delivery d
        LEFT JOIN LATERAL (SELECT status_code, error FROM attempt WHERE delivery_id = d.id ORDER BY attempted_at DESC, id DESC LIMIT 1) a ON true
        WHERE d.endpoint_id = ? AND d.status = 'dead' ORDER BY d.seq LIMIT 500
        """).param(endpointId).query((rs, i) -> {
          ObjectNode n = Envelope.JSON.createObjectNode();
          n.put("seq", rs.getLong("seq"));
          n.put("event_id", rs.getString("event_id"));
          n.put("event_type", rs.getString("event_type"));
          n.put("entity_id", rs.getString("entity_id"));
          n.put("entity_version", rs.getLong("entity_version"));
          n.put("attempts", rs.getInt("attempts"));
          n.put("created_at", rs.getTimestamp("created_at").toInstant().toString());
          int code = rs.getInt("status_code");
          if (rs.wasNull()) n.putNull("last_status_code"); else n.put("last_status_code", code);
          n.put("last_error", rs.getString("error"));
          return n;
        }).list().forEach(out::add);
    return out;
  }
}
