package io.hookforge.server;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Moves unprocessed outbox rows to per-endpoint deliveries. Rows are claimed with FOR UPDATE SKIP LOCKED and
 * marked processed in the same transaction. One relay works at a time, so sequence numbers become visible in order.
 *
 * <p>A scan from the start of the unprocessed index reads the dead entry of every row processed since the oldest
 * open snapshot. So a relay remembers two things: the highest outbox id it has passed, and the database snapshot
 * it last saw. A row it has not processed either has a higher id, or was written by a transaction that was still
 * running (or had not started) at that snapshot. The second case is what makes late commits safe: this is not an
 * "id &gt; last seen" cursor. A new relay knows neither and reads everything once.
 */
public final class Relay {
  private record Row(long id, String eventId, String type, String entityId, long version, String data) {
    static final String COLUMNS = "id, event_id, event_type, entity_id, entity_version, payload";
  }

  /** What this relay has certainly dealt with: see the class comment. */
  private record Seen(long highestId, String xmax, String[] running) {}

  private final JdbcClient jdbc;
  private final TransactionTemplate tx;
  private final Consumer<String> faultPoint;
  private Seen seen = new Seen(0, "0", new String[0]);
  private final Map<String, Long> lastAssigned = new HashMap<>();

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
  public synchronized int runOnce(int batch) {
    Integer n = tx.execute(status -> {
      jdbc.sql("SELECT 1 FROM pg_advisory_xact_lock(727275)").query(Integer.class).single();
      // Taken before the rows are read: whatever committed before this is visible to the reads below.
      Object[] snapshot = jdbc.sql("""
          SELECT pg_snapshot_xmax(s)::text, ARRAY(SELECT x::text FROM pg_snapshot_xip(s) x) FROM pg_current_snapshot() s
          """).query((rs, i) -> new Object[] {rs.getString(1), rs.getArray(2).getArray()}).single();

      long newest = jdbc.sql("SELECT coalesce(max(id), 0) FROM outbox").query(Long.class).single();

      // Transaction ids going backwards means this is a different database (a restore or a logical failover):
      // what was seen before says nothing about it, so read everything again.
      if (Long.compareUnsigned(Long.parseUnsignedLong((String) snapshot[0]), Long.parseUnsignedLong(seen.xmax())) < 0) {
        seen = new Seen(0, "0", new String[0]);
      }

      // Late commits first: they have lower ids than the new rows. "id + 0" keeps the planner off the id index,
      // which would read the dead entry of every processed row.
      // Skipped by a new relay, whose "id > 0" read below already covers everything.
      List<Long> late = seen.highestId() == 0 ? new ArrayList<>() : new ArrayList<>(jdbc.sql("""
          SELECT id FROM outbox WHERE processed_at IS NULL AND txid = ANY (cast(:running AS text[])::xid8[]) AND id + 0 <= :highest
          UNION ALL
          SELECT id FROM outbox WHERE processed_at IS NULL AND txid >= cast(:xmax AS xid8) AND id + 0 <= :highest
          """).param("running", seen.running()).param("xmax", seen.xmax()).param("highest", seen.highestId()).query(Long.class).list());
      late.sort(Comparator.naturalOrder());
      boolean moreLate = late.size() > batch;
      if (moreLate) late = late.subList(0, batch);
      List<Long> fresh = late.size() >= batch ? List.of() : jdbc.sql("SELECT id FROM outbox WHERE processed_at IS NULL AND id > ? ORDER BY id LIMIT ?")
          .params(seen.highestId(), batch - late.size()).query(Long.class).list();
      List<Long> wanted = new ArrayList<>(late);
      wanted.addAll(fresh);

      List<Row> rows = wanted.isEmpty() ? List.of() : jdbc.sql("SELECT " + Row.COLUMNS + " FROM outbox WHERE id = ANY (?) AND processed_at IS NULL ORDER BY id FOR UPDATE SKIP LOCKED")
          .param(wanted.toArray(Long[]::new))
          .query((rs, i) -> new Row(rs.getLong(1), rs.getString(2), rs.getString(3), rs.getString(4), rs.getLong(5), rs.getString(6)))
          .list();
      fanOut(rows);

      // A row skipped because someone else holds its lock must be offered again, so then nothing moves on.
      if (rows.size() == wanted.size()) {
        // With fewer new rows than asked for, everything up to the newest id has been looked at.
        long passed = late.size() + fresh.size() < batch ? Math.max(newest, seen.highestId()) : seen.highestId();
        Seen next = new Seen(fresh.isEmpty() ? passed : Math.max(passed, fresh.getLast()),
            moreLate ? seen.xmax() : (String) snapshot[0], moreLate ? seen.running() : (String[]) snapshot[1]);
        AfterCommit.run(() -> seen = next);
      }
      return rows.size();
    });
    return n == null ? 0 : n;
  }

  private void fanOut(List<Row> rows) {
    Map<String, long[]> sequences = new HashMap<>(); // endpoint -> {value before this batch, last value used}
    for (Row r : rows) {
      // Filter first, then number: endpoints that do not subscribe never see a gap.
      List<String> targets = jdbc.sql("SELECT id FROM endpoint WHERE cardinality(event_types) = 0 OR ? = ANY (event_types) ORDER BY id")
          .param(r.type()).query(String.class).list();
      for (String endpointId : targets) {
        long[] sequence = sequences.computeIfAbsent(endpointId, id -> {
          long last = Sequences.highest(jdbc, id, lastAssigned.getOrDefault(id, 0L));
          return new long[] {last, last};
        });
        long seq = ++sequence[1];
        String body = Envelope.event(r.type(), r.eventId(), "live", seq, r.entityId(), r.version(), r.data());
        jdbc.sql("""
            INSERT INTO delivery (event_id, endpoint_id, event_type, entity_id, entity_version, payload, seq)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """).params(r.eventId(), endpointId, r.type(), r.entityId(), r.version(), body, seq).update();
        faultPoint.accept("after-fanout");
      }
      jdbc.sql("UPDATE outbox SET processed_at = now() WHERE id = ?").param(r.id()).update();
    }
    // Append the new value and remove the previous one, so the current one is always the newest index entry.
    sequences.forEach((endpointId, sequence) -> {
      jdbc.sql("INSERT INTO sequence_counter (endpoint_id, lane, last_seq) VALUES (?, 'live', ?)").params(endpointId, sequence[1]).update();
      jdbc.sql("DELETE FROM sequence_counter WHERE endpoint_id = ? AND lane = 'live' AND last_seq = ?").params(endpointId, sequence[0]).update();
      AfterCommit.run(() -> lastAssigned.put(endpointId, sequence[1]));
    });
  }
}
