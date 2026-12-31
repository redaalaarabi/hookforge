package io.hookforge.server;

import io.hookforge.receiver.Signing;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Consumer;
import java.util.function.IntFunction;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Claims ready deliveries with a lease, sends them, and records the result. If the process dies after a
 * claim, the lease expires and another run sends the delivery again (at least once).
 *
 * <p>Claiming is per endpoint, under a lock on the endpoint row, so the concurrency cap holds across
 * dispatcher instances. Per endpoint the lanes are claimed live, then retry, then replay, and replay is rate limited.
 */
public final class Dispatcher {
  /**
   * @param lease how long a claim is valid; must be longer than requestTimeout
   * @param backoff maps failed attempts so far (1, 2, ...) to the wait before the next attempt
   * @param batch most deliveries claimed per endpoint, per lane, per run
   * @param circuitThreshold consecutive failures that open an endpoint's circuit
   * @param circuitOpen how long a circuit stays open before one probe delivery is allowed
   * @param replayPerSecond ceiling for replay-lane sends from this dispatcher instance
   */
  public record Config(Duration lease, Duration requestTimeout, int maxAttempts, IntFunction<Duration> backoff, int batch,
                       int circuitThreshold, Duration circuitOpen, double replayPerSecond) {
    public Config {
      if (lease.compareTo(requestTimeout) <= 0) throw new IllegalArgumentException("lease must be longer than requestTimeout");
    }

    public static Config defaults() {
      Duration[] steps = {Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofMinutes(2), Duration.ofMinutes(10), Duration.ofHours(1), Duration.ofHours(6), Duration.ofHours(12)};
      return new Config(Duration.ofSeconds(60), Duration.ofSeconds(10), 8, n -> steps[Math.min(n, steps.length) - 1], 50, 5, Duration.ofSeconds(30), 50);
    }
  }

  record Claimed(long id, String eventId, String endpointId, String url, String payload, int attempts, String lane, List<String> secrets) {}

  private final JdbcClient jdbc;
  private final TransactionTemplate tx;
  private final HttpClient http = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).connectTimeout(Duration.ofSeconds(5)).build();
  private final ExecutorService sends = Executors.newVirtualThreadPerTaskExecutor(); // stopped by stop()
  private final Config config;
  private final Consumer<String> faultPoint;
  private final TokenBucket replayBucket;
  private final Map<String, LiveQueue> queues = new ConcurrentHashMap<>();
  private volatile java.util.function.LongConsumer claimTimer = n -> {};
  private volatile boolean running;
  private Thread loop;

  public Dispatcher(JdbcClient jdbc, TransactionTemplate tx, Config config) {
    this(jdbc, tx, config, p -> {});
  }

  /** faultPoint is called with "after-claim" and "after-send"; tests throw from it to simulate a crash. */
  public Dispatcher(JdbcClient jdbc, TransactionTemplate tx, Config config, Consumer<String> faultPoint) {
    this.jdbc = jdbc;
    this.tx = tx;
    this.config = config;
    this.faultPoint = faultPoint;
    this.replayBucket = new TokenBucket(config.replayPerSecond(), System::nanoTime);
  }

  /** Claims and sends one round, waiting for the sends to finish. Returns the number of deliveries attempted. */
  public int runOnce() {
    List<CompletableFuture<Void>> futures = claimAndStart();
    try {
      for (var f : futures) f.join();
    } catch (CompletionException e) {
      if (e.getCause() instanceof RuntimeException r) throw r;
      throw e;
    }
    return futures.size();
  }

  /** Starts a background loop that keeps claiming without waiting for slow sends. */
  public synchronized void start(Duration poll) {
    if (running) return;
    running = true;
    loop = Thread.ofPlatform().name("hookforge-dispatcher").start(() -> {
      while (running) {
        try {
          if (claimAndStart().isEmpty()) Thread.sleep(poll.toMillis());
        } catch (InterruptedException e) {
          return;
        } catch (RuntimeException e) {
          try {
            Thread.sleep(poll.toMillis());
          } catch (InterruptedException ie) {
            return;
          }
        }
      }
    });
  }

  /** Stops the loop and interrupts sends in progress. Interrupted deliveries are left claimed and recover when the lease expires. */
  public synchronized void stop() {
    running = false;
    if (loop != null) loop.interrupt();
    sends.shutdownNow();
    try {
      sends.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private List<CompletableFuture<Void>> claimAndStart() {
    List<Claimed> claimed = claim();
    faultPoint.accept("after-claim");
    List<CompletableFuture<Void>> futures = new ArrayList<>();
    for (Claimed c : claimed) futures.add(CompletableFuture.runAsync(() -> deliver(c), sends));
    return futures;
  }

  private void deliver(Claimed c) {
    long start = System.nanoTime();
    Integer code = null;
    String error = null;
    try {
      code = send(c);
    } catch (InterruptedException e) {
      // Shutting down. Leave the delivery claimed; the lease expires and it is sent again.
      Thread.currentThread().interrupt();
      return;
    } catch (Exception e) {
      error = e.getClass().getSimpleName() + ": " + e.getMessage();
    }
    faultPoint.accept("after-send");
    record(c, code, error, (int) ((System.nanoTime() - start) / 1_000_000));
  }

  /** Receives the duration in nanoseconds of every claim round (all endpoints). For benchmarks. */
  public void setClaimTimer(java.util.function.LongConsumer timer) {
    this.claimTimer = timer;
  }

  private synchronized List<Claimed> claim() {
    long t0 = System.nanoTime();
    try {
      return claimAll();
    } finally {
      claimTimer.accept(System.nanoTime() - t0);
    }
  }

  private List<Claimed> claimAll() {
    // Endpoints that may have work. The highest sequence number costs one index probe however old the history is.
    String[] ids = queues.keySet().toArray(String[]::new);
    Long[] hints = Arrays.stream(ids).map(id -> queues.get(id).highestSeen()).toArray(Long[]::new);
    var endpoints = jdbc.sql("""
        SELECT e.id, e.ordering,
               coalesce((SELECT last_seq FROM sequence_counter c WHERE c.endpoint_id = e.id AND c.lane = 'live'
                         AND c.last_seq >= coalesce(h.hint, 0) ORDER BY last_seq DESC LIMIT 1), 0) AS highest,
               -- A scalar subquery, not EXISTS: EXISTS may be planned as one scan without the endpoint condition.
               coalesce((SELECT true FROM delivery d WHERE d.endpoint_id = e.id AND d.status = 'ready' AND d.lane IN ('retry', 'replay')
                         AND d.next_attempt_at <= now() AND (d.locked_until IS NULL OR d.locked_until < now()) LIMIT 1), false) AS requeued
        FROM endpoint e LEFT JOIN unnest(:ids, :hints) AS h (id, hint) ON h.id = e.id
        WHERE e.circuit_open_until IS NULL OR e.circuit_open_until <= now()
        """).param("ids", ids).param("hints", hints).query((rs, i) -> new Object[] {rs.getString(1), rs.getString(2), rs.getLong(3), rs.getBoolean(4)}).list();
    List<Claimed> out = new ArrayList<>();
    for (Object[] e : endpoints) {
      LiveQueue queue = queues.get((String) e[0]);
      if ((Boolean) e[3] || queue == null || !queue.ordering().equals(e[1]) || queue.mayHaveWork((Long) e[2])) {
        out.addAll(claimEndpoint((String) e[0]));
      }
    }
    return out;
  }

  private List<Claimed> claimEndpoint(String endpointId) {
    return tx.execute(s -> {
      // Lock the endpoint row so two dispatchers cannot both fill the same free slots. NO KEY UPDATE does not
      // conflict with the lock a foreign key check takes, so an uncommitted delivery insert does not stop claims.
      var ep = jdbc.sql("""
          SELECT url, secret, CASE WHEN previous_secret_expires_at > now() THEN previous_secret END, max_concurrency, ordering,
                 (circuit_open_until IS NULL OR circuit_open_until <= now()) AS closed_or_half_open,
                 (circuit_open_until IS NOT NULL) AS half_open
          FROM endpoint WHERE id = ? FOR NO KEY UPDATE SKIP LOCKED
          """).param(endpointId).query((rs, i) -> new Object[] {rs.getString(1), rs.getString(2), rs.getString(3), rs.getInt(4), rs.getString(5), rs.getBoolean(6), rs.getBoolean(7)}).optional();
      if (ep.isEmpty() || !(Boolean) ep.get()[5]) return List.<Claimed>of();
      Object[] e = ep.get();
      String ordering = (String) e[4];
      boolean unordered = ordering.equals("none");
      LiveQueue known = queues.get(endpointId);
      LiveQueue queue = known != null && known.ordering().equals(ordering) ? known.copy() : new LiveQueue(ordering);
      long highest = Sequences.highest(jdbc, endpointId, queue.highestSeen());

      // Requests in flight. Claims of this endpoint are serialized by the row lock above. Live requests are at or
      // above the queue's floor, or are parked heads; the retry and replay lanes are read in full.
      queue.checkAgainst(highest);
      List<String> inFlightEntities = new ArrayList<>(jdbc.sql("""
          SELECT entity_id FROM delivery WHERE endpoint_id = :ep AND status = 'ready' AND lane = 'live' AND seq >= :floor
            AND locked_until IS NOT NULL AND locked_until > now()
          UNION ALL
          SELECT entity_id FROM delivery WHERE endpoint_id = :ep AND status = 'ready' AND lane IN ('retry', 'replay')
            AND locked_until IS NOT NULL AND locked_until > now()
          """).param("ep", endpointId).param("floor", queue.floor()).query(String.class).list());
      List<LiveQueue.Row> parkedHeads = queue.parkedHeads(jdbc, endpointId);
      parkedHeads.stream().filter(LiveQueue.Row::leased).forEach(r -> inFlightEntities.add(r.entityId()));
      Set<String> busy = new HashSet<>(inFlightEntities);
      int inFlight = inFlightEntities.size();
      int slots = (Integer) e[3] - inFlight;
      if ((Boolean) e[6]) slots = Math.min(slots, 1 - inFlight); // half-open: one probe at a time
      int want = Math.max(0, Math.min(slots, config.batch()));

      // The live lane is read first and the retry lane after it (see LiveQueue).
      List<LiveQueue.Row> retries = new ArrayList<>();
      List<LiveQueue.Row> live = queue.scan(jdbc, endpointId, parkedHeads, highest, () -> {
        if (unordered) return Map.of();
        retries.clear();
        retries.addAll(requeued(endpointId, false, want));
        Map<String, Long> heads = new HashMap<>();
        retries.forEach(r -> heads.put(r.entityId(), r.seq()));
        return heads;
      }, busy, want);
      if (unordered) retries.addAll(requeued(endpointId, true, want));
      AfterCommit.run(() -> queues.put(endpointId, queue));

      List<Long> ids = new ArrayList<>();
      Set<String> taken = new HashSet<>(); // the lanes can offer the same entity
      select(ids, taken, live, busy, unordered, Math.min(want, slots));
      if (!retries.isEmpty()) {
        select(ids, taken, retryable(endpointId, ordering, queue, retries), busy, unordered, Math.min(want, slots - ids.size()));
      }
      int replayRoom = Math.min(want, slots - ids.size());
      if (replayRoom > 0) {
        List<LiveQueue.Row> replays = replayable(endpointId, unordered, busy, taken, replayRoom);
        int allowed = replays.isEmpty() ? 0 : replayBucket.take(replays.size());
        select(ids, taken, replays, busy, unordered, allowed);
      }
      if (ids.isEmpty()) return List.<Claimed>of();
      List<String> secrets = e[2] == null ? List.of((String) e[1]) : List.of((String) e[1], (String) e[2]);
      // "Not finished" is written this way on purpose: with status = 'ready' the planner may look these ids up in a
      // partial index on pending rows, which after an ANALYZE of an empty queue it believes to be tiny.
      return jdbc.sql("""
          UPDATE delivery SET locked_until = now() + make_interval(secs => :lease)
          WHERE id = ANY (:ids) AND status <> 'done' AND status <> 'dead' AND (locked_until IS NULL OR locked_until < now())
          RETURNING id, event_id, payload, attempts, lane
          """)
          .param("lease", config.lease().toMillis() / 1000.0).param("ids", ids.toArray(Long[]::new))
          .query((rs, i) -> new Claimed(rs.getLong(1), rs.getString(2), endpointId, (String) e[0], rs.getString(3), rs.getInt(4), rs.getString(5), secrets))
          .list();
    });
  }

  /**
   * Replayed deliveries that may go now, lowest sequence first; for ordered endpoints only the first pending replay
   * of each entity. Reads in sequence order until it has max of them.
   */
  private List<LiveQueue.Row> replayable(String endpointId, boolean unordered, Set<String> busy, Set<String> taken, int max) {
    List<LiveQueue.Row> out = new ArrayList<>();
    Set<String> seen = new HashSet<>();
    long from = 0;
    for (int page = 100; ; page = Math.min(page * 2, 5_000)) {
      List<LiveQueue.Row> rows = jdbc.sql("SELECT " + LiveQueue.Row.COLUMNS
              + " FROM delivery WHERE endpoint_id = :ep AND status = 'ready' AND lane = 'replay' AND seq >= :from ORDER BY seq LIMIT :page")
          .param("ep", endpointId).param("from", from).param("page", page).query((rs, i) -> LiveQueue.Row.of(rs)).list();
      for (LiveQueue.Row r : rows) {
        boolean head = unordered || seen.add(r.entityId());
        if (head && r.due() && !r.leased() && (unordered || !busy.contains(r.entityId()) && !taken.contains(r.entityId()))) out.add(r);
        if (out.size() == max) return out;
      }
      if (rows.size() < page) return out;
      from = rows.getLast().seq() + 1;
    }
  }

  /**
   * Pending deliveries of the retry lane. Ordered endpoints: the first one of each entity, all of them, because each
   * blocks later live deliveries of its entity. Unordered: those due now, up to max. The cost grows with the
   * retry lane's own history.
   */
  private List<LiveQueue.Row> requeued(String endpointId, boolean unordered, int max) {
    String from = " FROM delivery WHERE endpoint_id = :ep AND status = 'ready' AND lane = 'retry' ";
    String sql = unordered
        ? "SELECT " + LiveQueue.Row.COLUMNS + from + "AND next_attempt_at <= now() AND (locked_until IS NULL OR locked_until < now()) ORDER BY seq LIMIT :max"
        : "SELECT * FROM (SELECT DISTINCT ON (entity_id) " + LiveQueue.Row.COLUMNS + from + "ORDER BY entity_id, seq) h ORDER BY seq";
    var query = jdbc.sql(sql).param("ep", endpointId);
    if (unordered) query = query.param("max", max);
    return query.query((rs, i) -> LiveQueue.Row.of(rs)).list();
  }

  /** Retry heads that are due and have no earlier pending live delivery to wait for. */
  private List<LiveQueue.Row> retryable(String endpointId, String ordering, LiveQueue queue, List<LiveQueue.Row> retries) {
    List<LiveQueue.Row> due = retries.stream().filter(r -> r.due() && !r.leased()).toList();
    if (ordering.equals("none")) return due;
    if (ordering.equals("endpoint")) {
      // Only the oldest pending delivery of the endpoint may go. The floor is the oldest pending live one.
      LiveQueue.Row oldest = retries.getFirst();
      return due.contains(oldest) && !livePending(endpointId, null, queue.floor(), oldest.seq()) ? List.of(oldest) : List.of();
    }
    return due.stream()
        .filter(r -> !queue.parkedBefore(r.entityId(), r.seq()) && !livePending(endpointId, r.entityId(), queue.floor(), r.seq()))
        .limit(config.batch()) // lazy: a failing endpoint may have thousands of retries waiting
        .toList();
  }

  private boolean livePending(String endpointId, String entityId, long from, long before) {
    if (from >= before) return false;
    return jdbc.sql("""
        SELECT EXISTS (SELECT 1 FROM delivery WHERE endpoint_id = :ep AND status = 'ready' AND lane = 'live'
                       AND seq >= :from AND seq < :before AND (cast(:entity AS text) IS NULL OR entity_id = :entity))
        """).param("ep", endpointId).param("from", from).param("before", before).param("entity", entityId).query(Boolean.class).single();
  }

  private static void select(List<Long> ids, Set<String> taken, List<LiveQueue.Row> rows, Set<String> busy, boolean unordered, int max) {
    int added = 0;
    for (LiveQueue.Row r : rows) {
      if (added >= max) return;
      if (unordered || !busy.contains(r.entityId()) && taken.add(r.entityId())) {
        ids.add(r.id());
        added++;
      }
    }
  }

  private int send(Claimed c) throws Exception {
    long ts = Instant.now().getEpochSecond();
    var headers = Signing.headers(c.secrets(), c.eventId(), ts, c.payload());
    HttpRequest.Builder req = HttpRequest.newBuilder(URI.create(c.url()))
        .timeout(config.requestTimeout())
        .header("content-type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(c.payload()));
    headers.forEach(req::header);
    return http.send(req.build(), HttpResponse.BodyHandlers.discarding()).statusCode();
  }

  private void record(Claimed c, Integer code, String error, int ms) {
    boolean ok = code != null && code >= 200 && code < 300;
    // Network errors, timeouts, 5xx, 408 and 429 say the endpoint is unhealthy. Other 4xx say this one message was refused.
    boolean endpointFailure = code == null || code >= 500 || code == 408 || code == 429;
    int failures = c.attempts() + 1;
    tx.executeWithoutResult(s -> {
      jdbc.sql("INSERT INTO attempt (delivery_id, endpoint_id, status_code, error, duration_ms) VALUES (?, ?, ?, ?, ?)")
          .params(c.id(), c.endpointId(), code, error, ms).update();
      if (ok) {
        jdbc.sql("UPDATE delivery SET status = 'done', attempts = ?, locked_until = NULL WHERE id = ?").params(failures, c.id()).update();
        jdbc.sql("UPDATE endpoint SET consecutive_failures = 0, circuit_open_until = NULL WHERE id = ? AND (consecutive_failures <> 0 OR circuit_open_until IS NOT NULL)")
            .param(c.endpointId()).update();
        return;
      }
      String nextLane = c.lane().equals("replay") ? "replay" : "retry";
      if (failures >= config.maxAttempts()) {
        jdbc.sql("UPDATE delivery SET status = 'dead', attempts = ?, locked_until = NULL WHERE id = ?").params(failures, c.id()).update();
      } else {
        jdbc.sql("UPDATE delivery SET attempts = ?, lane = ?, locked_until = NULL, next_attempt_at = now() + make_interval(secs => ?) WHERE id = ?")
            .params(failures, nextLane, config.backoff().apply(failures).toMillis() / 1000.0, c.id()).update();
      }
      if (endpointFailure) {
        jdbc.sql("""
            UPDATE endpoint SET consecutive_failures = consecutive_failures + 1,
              circuit_open_until = CASE WHEN consecutive_failures + 1 >= ? THEN now() + make_interval(secs => ?) ELSE circuit_open_until END
            WHERE id = ?
            """).params(config.circuitThreshold(), config.circuitOpen().toMillis() / 1000.0, c.endpointId()).update();
      }
    });
  }
}
