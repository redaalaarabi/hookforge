package io.hookforge.server;

import io.hookforge.receiver.Signing;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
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

  private List<Claimed> claim() {
    long t0 = System.nanoTime();
    try {
      return claimAll();
    } finally {
      claimTimer.accept(System.nanoTime() - t0);
    }
  }

  private List<Claimed> claimAll() {
    List<String> endpoints = jdbc.sql("""
        SELECT DISTINCT d.endpoint_id FROM delivery d JOIN endpoint e ON e.id = d.endpoint_id
        WHERE d.status = 'ready' AND d.next_attempt_at <= now() AND (d.locked_until IS NULL OR d.locked_until < now())
          AND (e.circuit_open_until IS NULL OR e.circuit_open_until <= now())
        """).query(String.class).list();
    List<Claimed> out = new ArrayList<>();
    for (String id : endpoints) out.addAll(claimEndpoint(id));
    return out;
  }

  private List<Claimed> claimEndpoint(String endpointId) {
    return tx.execute(s -> {
      // Lock the endpoint row so two dispatchers cannot both fill the same free slots.
      var ep = jdbc.sql("""
          SELECT url, secret, CASE WHEN previous_secret_expires_at > now() THEN previous_secret END, max_concurrency, ordering,
                 (circuit_open_until IS NULL OR circuit_open_until <= now()) AS closed_or_half_open,
                 (circuit_open_until IS NOT NULL) AS half_open
          FROM endpoint WHERE id = ? FOR UPDATE SKIP LOCKED
          """).param(endpointId).query((rs, i) -> new Object[] {rs.getString(1), rs.getString(2), rs.getString(3), rs.getInt(4), rs.getString(5), rs.getBoolean(6), rs.getBoolean(7)}).optional();
      if (ep.isEmpty() || !(Boolean) ep.get()[5]) return List.<Claimed>of();
      Object[] e = ep.get();
      // Entities with a request in flight, in any lane. Claims of this endpoint are serialized by the row lock above.
      List<String> busy = new ArrayList<>(jdbc.sql("SELECT entity_id FROM delivery WHERE endpoint_id = ? AND status = 'ready' AND locked_until > now()")
          .param(endpointId).query(String.class).list());
      int inFlight = busy.size();
      int slots = (Integer) e[3] - inFlight;
      if ((Boolean) e[6]) slots = Math.min(slots, 1 - inFlight); // half-open: one probe at a time
      List<String> secrets = e[2] == null ? List.of((String) e[1]) : List.of((String) e[1], (String) e[2]);
      List<Claimed> out = new ArrayList<>();
      for (String lane : List.of("live", "retry", "replay")) {
        int limit = Math.min(slots - out.size(), config.batch());
        if (lane.equals("replay") && limit > 0) limit = replayBucket.take(limit);
        if (limit <= 0) continue;
        // The candidate ids are computed once (ARRAY subquery), then leased. No join, so the cost of a claim does
        // not depend on the planner's row estimates, which lag badly right after a large replay is queued.
        // Claimers of one endpoint are serialized by the endpoint row lock; the outer conditions recheck each row.
        var rows = jdbc.sql("""
            UPDATE delivery d SET locked_until = now() + make_interval(secs => :lease)
            WHERE d.id = ANY (ARRAY(""" + candidates(e[4].toString(), lane) + """
              )) AND d.status = 'ready' AND (d.locked_until IS NULL OR d.locked_until < now())
            RETURNING d.id, d.event_id, d.payload, d.attempts, d.lane, d.entity_id
            """)
            .param("lease", config.lease().toMillis() / 1000.0).param("ep", endpointId).param("lane", lane)
            .param("n", limit).param("busy", busy.toArray(String[]::new))
            .query((rs, i) -> new Object[] {rs.getLong(1), rs.getString(2), rs.getString(3), rs.getInt(4), rs.getString(5), rs.getString(6)}).list();
        for (Object[] r : rows) busy.add((String) r[5]);
        for (Object[] r : rows) out.add(new Claimed((Long) r[0], (String) r[1], endpointId, (String) e[0], (String) r[2], (Integer) r[3], (String) r[4], secrets));
      }
      return out;
    });
  }

  /**
   * SQL selecting the ids this lane may claim now, lowest sequence first. Ordering "none": any due delivery.
   * Otherwise a delivery must be first in its queue and its entity must have no request in flight. Live and retry
   * deliveries form one queue per entity ("entity") or per endpoint ("endpoint"). Replayed deliveries do not wait
   * for that queue; among themselves they form one queue per entity.
   */
  static String candidates(String ordering, String lane) {
    String due = " h.lane = :lane AND h.next_attempt_at <= now() AND (h.locked_until IS NULL OR h.locked_until < now()) ";
    String ready = " FROM delivery WHERE endpoint_id = :ep AND status = 'ready' ";
    if (ordering.equals("none")) {
      return "SELECT h.id FROM delivery h WHERE h.endpoint_id = :ep AND h.status = 'ready' AND" + due + "ORDER BY h.seq LIMIT :n";
    }
    String free = "AND h.entity_id <> ALL (:busy) ";
    if (ordering.equals("endpoint") && !lane.equals("replay")) {
      return "SELECT h.id FROM (SELECT *" + ready + "AND lane <> 'replay' ORDER BY seq LIMIT 1) h WHERE" + due + free + "LIMIT :n";
    }
    String queue = lane.equals("replay") ? "AND lane = 'replay' " : "AND lane <> 'replay' ";
    return "SELECT h.id FROM (SELECT DISTINCT ON (entity_id) *" + ready + queue + "ORDER BY entity_id, seq) h WHERE" + due + free
        + "ORDER BY h.seq LIMIT :n";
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
