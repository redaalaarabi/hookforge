package io.hookforge.server;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Supplier;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Where one dispatcher instance reads an endpoint's live lane from.
 *
 * <p>While an old snapshot is open, index entries of finished deliveries cannot be removed, and a scan from the
 * start of the pending index reads every one of them. So the dispatcher remembers where to start. This is safe for
 * the live lane because only the relay adds to it, in sequence order, one relay at a time: no live delivery can
 * appear below a sequence number already seen. Retries and replays have their own lanes.
 *
 * <p>Invariant: every pending live delivery of the endpoint has seq &gt;= floor, or its seq is in parked. Parked
 * deliveries wait behind an earlier one of the same entity (entity ordering only) and are looked up by key, so
 * that a failing entity does not hold the floor back. A new instance starts at zero and reads everything once.
 *
 * <p>Each statement sees its own snapshot, and a delivery can move from the live lane to the retry lane between
 * two of them. Live rows are therefore always read before the retry lane, so such a move cannot be missed.
 */
final class LiveQueue {
  record Row(long id, long seq, String entityId, boolean due, boolean leased) {
    static final String COLUMNS = "id, seq, entity_id, next_attempt_at <= now() AS due, coalesce(locked_until > now(), false) AS leased";

    static Row of(java.sql.ResultSet rs) throws java.sql.SQLException {
      return new Row(rs.getLong("id"), rs.getLong("seq"), rs.getString("entity_id"), rs.getBoolean("due"), rs.getBoolean("leased"));
    }
  }

  /** Parked sequence numbers kept in memory per endpoint. Beyond this the floor stops advancing. */
  static final int MAX_PARKED = 100_000;
  private static final int FIRST_PAGE = 100;
  private static final int MAX_PAGE = 5_000;
  private static final String PENDING = "SELECT " + Row.COLUMNS + " FROM delivery WHERE endpoint_id = :ep AND status = 'ready' AND lane = 'live' ";

  private final String ordering;
  private long floor;
  private long highestSeen;
  private int parkedCount;
  private final Map<String, TreeSet<Long>> parked = new HashMap<>();

  LiveQueue(String ordering) {
    this.ordering = ordering;
  }

  LiveQueue copy() {
    LiveQueue c = new LiveQueue(ordering);
    c.floor = floor;
    c.highestSeen = highestSeen;
    c.parkedCount = parkedCount;
    parked.forEach((entity, seqs) -> c.parked.put(entity, new TreeSet<>(seqs)));
    return c;
  }

  String ordering() {
    return ordering;
  }

  long floor() {
    return floor;
  }

  /** The highest sequence number assigned when this queue was last read; a lower bound for the next lookup. */
  long highestSeen() {
    return highestSeen;
  }

  /** Forgets everything if the sequence numbers went backwards, for example after a restore from backup. */
  void checkAgainst(long highestAssigned) {
    highestSeen = highestAssigned;
    if (highestAssigned + 1 < floor) {
      floor = 0;
      parked.clear();
      parkedCount = 0;
    }
  }

  /** True if a parked delivery of this entity has a lower sequence number. */
  boolean parkedBefore(String entityId, long seq) {
    TreeSet<Long> seqs = parked.get(entityId);
    return seqs != null && seqs.first() < seq;
  }

  /** False only if there is certainly no pending live delivery, given the highest sequence number assigned. */
  boolean mayHaveWork(long highestAssigned) {
    return highestAssigned >= floor || !parked.isEmpty() || highestAssigned + 1 < floor;
  }

  /**
   * The first pending parked delivery of each entity, lowest sequence first. Finished ones are forgotten.
   * Deliveries of one entity finish in order, so this usually takes one query.
   */
  List<Row> parkedHeads(JdbcClient jdbc, String endpointId) {
    List<Row> heads = new ArrayList<>();
    List<String> open = new ArrayList<>(parked.keySet());
    for (int look = 1; !open.isEmpty(); look = Math.min(look * 2, MAX_PAGE)) {
      List<Long> probe = new ArrayList<>();
      for (String entity : open) parked.get(entity).stream().limit(look).forEach(probe::add);
      Map<String, Row> found = new HashMap<>();
      for (Row r : bySeq(jdbc, endpointId, probe)) found.putIfAbsent(r.entityId(), r);
      List<String> unresolved = new ArrayList<>();
      for (String entity : open) {
        TreeSet<Long> seqs = parked.get(entity);
        Row head = found.get(entity);
        if (head != null) {
          while (seqs.first() < head.seq()) {
            seqs.pollFirst();
            parkedCount--;
          }
          heads.add(head);
          continue;
        }
        for (int i = 0; i < look && !seqs.isEmpty(); i++) {
          seqs.pollFirst();
          parkedCount--;
        }
        if (seqs.isEmpty()) parked.remove(entity);
        else unresolved.add(entity);
      }
      open = unresolved;
    }
    heads.sort(Comparator.comparingLong(Row::seq));
    return heads;
  }

  /**
   * Returns up to want live deliveries that may be claimed now, lowest sequence first, and moves the floor past
   * deliveries that are finished or parked.
   *
   * @param heads the result of parkedHeads in this transaction
   * @param highestAssigned highest live sequence number, read before this call
   * @param retryHeads reads the lowest pending retry-lane sequence number per entity (empty if unordered)
   * @param busy entities with a request in flight
   */
  List<Row> scan(JdbcClient jdbc, String endpointId, List<Row> heads, long highestAssigned, Supplier<Map<String, Long>> retryHeads,
                 Set<String> busy, int want) {
    boolean unordered = ordering.equals("none");
    boolean endpointFifo = ordering.equals("endpoint");
    List<Row> claimable = new ArrayList<>();
    Set<String> seen = new HashSet<>(parked.keySet()); // entities whose first pending live delivery has been passed
    if (!heads.isEmpty()) {
      Map<String, Long> retries = retryHeads.get();
      for (Row r : heads) {
        if (retries.getOrDefault(r.entityId(), Long.MAX_VALUE) > r.seq()) offer(claimable, r, busy, unordered, want);
      }
    }

    long from = floor;
    int page = endpointFifo ? 1 : FIRST_PAGE;
    boolean advancing = true;
    while (true) {
      List<Row> rows = jdbc.sql(PENDING + "AND seq >= :from ORDER BY seq LIMIT :page").param("ep", endpointId).param("from", from).param("page", page)
          .query((rs, i) -> Row.of(rs)).list();
      Map<String, Long> retries = retryHeads.get(); // after the live rows, see above
      long oldestRetry = retries.values().stream().mapToLong(Long::longValue).min().orElse(Long.MAX_VALUE);
      for (Row r : rows) {
        boolean head = unordered
            || (endpointFifo ? r.seq() < oldestRetry
                             : seen.add(r.entityId()) && retries.getOrDefault(r.entityId(), Long.MAX_VALUE) > r.seq());
        if (advancing) {
          if (head || endpointFifo || parkedCount >= MAX_PARKED) {
            floor = r.seq();
            advancing = false;
          } else {
            if (parked.computeIfAbsent(r.entityId(), k -> new TreeSet<>()).add(r.seq())) parkedCount++;
            floor = r.seq() + 1;
          }
        }
        if (head) offer(claimable, r, busy, unordered, want);
      }
      if (endpointFifo && !rows.isEmpty()) break;
      if (rows.size() < page) {
        // Every live delivery up to highestAssigned committed before it was read, so none can still appear below.
        if (advancing) floor = Math.max(floor, Math.max(highestAssigned, rows.isEmpty() ? 0 : rows.getLast().seq()) + 1);
        break;
      }
      if (!advancing && claimable.size() >= want) break;
      from = rows.getLast().seq() + 1;
      page = Math.min(page * 2, MAX_PAGE);
    }
    return claimable;
  }

  private static List<Row> bySeq(JdbcClient jdbc, String endpointId, List<Long> seqs) {
    return jdbc.sql(PENDING + "AND seq = ANY (:seqs) ORDER BY seq").param("ep", endpointId).param("seqs", seqs.toArray(Long[]::new))
        .query((rs, i) -> Row.of(rs)).list();
  }

  private static void offer(List<Row> claimable, Row r, Set<String> busy, boolean unordered, int want) {
    if (claimable.size() < want && r.due() && !r.leased() && (unordered || !busy.contains(r.entityId()))) claimable.add(r);
  }
}
