package io.hookforge.receiver;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Receiver side of hookforge. For each delivery it verifies the signature, then runs your side effect and
 * records the sequence number in one database transaction. Checkpoint messages are stored, and missing()
 * returns what the sender has assigned but neither delivered nor still holds as pending.
 */
public final class Receiver {
  /** Your side effect. It runs on the same connection and transaction that records the sequence number. */
  public interface Effect {
    void apply(Connection tx, Message message) throws Exception;
  }

  public record Message(String eventId, String type, String lane, long seq, String entityId, long entityVersion, String dataJson) {}

  public enum Outcome { PROCESSED, DUPLICATE, STALE, CHECKPOINT, BAD_SIGNATURE, BAD_MESSAGE }

  private static final JsonMapper JSON = JsonMapper.builder().build();
  private final DataSource ds;
  private final List<String> secrets;
  private final Duration tolerance;

  public Receiver(DataSource ds, List<String> secrets, Duration tolerance) {
    this.ds = ds;
    this.secrets = secrets;
    this.tolerance = tolerance;
  }

  public void createTables() {
    try (Connection c = ds.getConnection(); Statement st = c.createStatement()) {
      st.execute("CREATE TABLE IF NOT EXISTS hookforge_received (lane text NOT NULL, seq bigint NOT NULL, event_id text NOT NULL, received_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (lane, seq))");
      st.execute("CREATE TABLE IF NOT EXISTS hookforge_entity_version (entity_id text PRIMARY KEY, version bigint NOT NULL)");
      st.execute("CREATE TABLE IF NOT EXISTS hookforge_checkpoint (lane text PRIMARY KEY, highest bigint NOT NULL, pending text NOT NULL, received_at timestamptz NOT NULL DEFAULT now())");
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  /**
   * Maps to an HTTP status in your handler: PROCESSED, DUPLICATE, STALE and CHECKPOINT mean 2xx;
   * BAD_SIGNATURE means 401; BAD_MESSAGE means 400. If the effect throws, nothing is recorded and the exception propagates (return 5xx).
   */
  public Outcome handle(Map<String, String> headers, String body, Effect effect) throws Exception {
    if (!Signing.verify(secrets, headers, body, tolerance, Instant.now())) return Outcome.BAD_SIGNATURE;
    JsonNode n;
    try {
      n = JSON.readTree(body);
    } catch (RuntimeException e) {
      return Outcome.BAD_MESSAGE;
    }
    String type = n.path("type").asString("");
    if (type.equals("hookforge.checkpoint")) {
      storeCheckpoint(n);
      return Outcome.CHECKPOINT;
    }
    if (!n.has("seq") || !n.has("lane")) return Outcome.BAD_MESSAGE;
    Message m = new Message(n.path("event_id").asString(), type, n.path("lane").asString(), n.path("seq").asLong(),
        n.path("entity_id").asString(), n.path("entity_version").asLong(), JSON.writeValueAsString(n.path("data")));
    try (Connection c = ds.getConnection()) {
      c.setAutoCommit(false);
      try {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO hookforge_received (lane, seq, event_id) VALUES (?, ?, ?) ON CONFLICT DO NOTHING")) {
          ps.setString(1, m.lane());
          ps.setLong(2, m.seq());
          ps.setString(3, m.eventId());
          if (ps.executeUpdate() == 0) {
            c.rollback();
            return Outcome.DUPLICATE;
          }
        }
        // A late or replayed request with an older entity version must not overwrite newer state.
        // The sequence number is still recorded, so the gap check treats it as received.
        boolean fresh;
        try (PreparedStatement ps = c.prepareStatement("""
            INSERT INTO hookforge_entity_version (entity_id, version) VALUES (?, ?)
            ON CONFLICT (entity_id) DO UPDATE SET version = EXCLUDED.version WHERE hookforge_entity_version.version < EXCLUDED.version
            """)) {
          ps.setString(1, m.entityId());
          ps.setLong(2, m.entityVersion());
          fresh = ps.executeUpdate() == 1;
        }
        if (fresh) effect.apply(c, m);
        c.commit();
        return fresh ? Outcome.PROCESSED : Outcome.STALE;
      } catch (Exception e) {
        c.rollback();
        throw e;
      }
    }
  }

  private void storeCheckpoint(JsonNode n) {
    try (Connection c = ds.getConnection(); PreparedStatement ps = c.prepareStatement("""
        INSERT INTO hookforge_checkpoint (lane, highest, pending) VALUES (?, ?, ?)
        ON CONFLICT (lane) DO UPDATE SET highest = EXCLUDED.highest, pending = EXCLUDED.pending, received_at = now()
        WHERE hookforge_checkpoint.highest <= EXCLUDED.highest
        """)) {
      ps.setString(1, n.path("lane").asString());
      ps.setLong(2, n.path("highest_assigned").asLong());
      ps.setString(3, JSON.writeValueAsString(n.path("pending")));
      ps.executeUpdate();
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  /** missing = assigned - received - pending, using the latest checkpoint for the lane. */
  public List<Range> missing(String lane) {
    try (Connection c = ds.getConnection()) {
      long highest;
      String pendingJson;
      try (PreparedStatement ps = c.prepareStatement("SELECT highest, pending FROM hookforge_checkpoint WHERE lane = ?")) {
        ps.setString(1, lane);
        try (ResultSet rs = ps.executeQuery()) {
          if (!rs.next()) return List.of();
          highest = rs.getLong(1);
          pendingJson = rs.getString(2);
        }
      }
      List<long[]> pending = new ArrayList<>();
      for (JsonNode r : JSON.readTree(pendingJson)) pending.add(new long[] {r.get(0).asLong(), r.get(1).asLong()});
      List<Long> missing = new ArrayList<>();
      try (PreparedStatement ps = c.prepareStatement("SELECT g FROM generate_series(1::bigint, ?) g WHERE NOT EXISTS (SELECT 1 FROM hookforge_received r WHERE r.lane = ? AND r.seq = g) ORDER BY g")) {
        ps.setLong(1, highest);
        ps.setString(2, lane);
        try (ResultSet rs = ps.executeQuery()) {
          while (rs.next()) {
            long g = rs.getLong(1);
            boolean isPending = false;
            for (long[] p : pending) isPending |= g >= p[0] && g <= p[1];
            if (!isPending) missing.add(g);
          }
        }
      }
      return Range.compress(missing);
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  /** Requests redelivery of everything missing. Returns the ranges requested. */
  public List<Range> repair(String lane, Redelivery redelivery) throws Exception {
    List<Range> m = missing(lane);
    if (!m.isEmpty()) redelivery.request(lane, m);
    return m;
  }
}
