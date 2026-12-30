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
import java.util.function.Consumer;
import java.util.function.IntFunction;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Claims ready deliveries with a lease, sends them, and records the result. If the process dies after a
 * claim, the lease expires and another run sends the delivery again (at least once).
 */
public final class Dispatcher {
  /** Settings. backoff maps the number of failed attempts so far (1, 2, ...) to the wait before the next one. */
  public record Config(Duration lease, Duration requestTimeout, int maxAttempts, IntFunction<Duration> backoff, int batch) {
    public static Config defaults() {
      Duration[] steps = {Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofMinutes(2), Duration.ofMinutes(10), Duration.ofHours(1), Duration.ofHours(6), Duration.ofHours(12)};
      return new Config(Duration.ofSeconds(60), Duration.ofSeconds(10), 8, n -> steps[Math.min(n, steps.length) - 1], 50);
    }
  }

  record Claimed(long id, String eventId, String endpointId, String url, String payload, int attempts, List<String> secrets) {}

  private final JdbcClient jdbc;
  private final TransactionTemplate tx;
  private final HttpClient http = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).connectTimeout(Duration.ofSeconds(5)).build();
  private final Config config;
  private final Consumer<String> faultPoint;

  public Dispatcher(JdbcClient jdbc, TransactionTemplate tx, Config config) {
    this(jdbc, tx, config, p -> {});
  }

  /** faultPoint is called with "after-claim" and "after-send"; tests throw from it to simulate a crash. */
  public Dispatcher(JdbcClient jdbc, TransactionTemplate tx, Config config, Consumer<String> faultPoint) {
    this.jdbc = jdbc;
    this.tx = tx;
    this.config = config;
    this.faultPoint = faultPoint;
  }

  /** Returns the number of deliveries attempted. */
  public int runOnce() {
    List<Claimed> claimed = claim();
    faultPoint.accept("after-claim");
    for (Claimed c : claimed) {
      long start = System.nanoTime();
      Integer code = null;
      String error = null;
      try {
        code = send(c);
      } catch (Exception e) {
        if (e instanceof InterruptedException) Thread.currentThread().interrupt();
        error = e.getClass().getSimpleName() + ": " + e.getMessage();
      }
      faultPoint.accept("after-send");
      record(c, code, error, (int) ((System.nanoTime() - start) / 1_000_000));
    }
    return claimed.size();
  }

  private List<Claimed> claim() {
    return tx.execute(s -> {
      var rows = jdbc.sql("""
          UPDATE delivery d SET locked_until = now() + make_interval(secs => :lease)
          FROM (SELECT id FROM delivery
                WHERE status = 'ready' AND next_attempt_at <= now() AND (locked_until IS NULL OR locked_until < now())
                ORDER BY next_attempt_at, id LIMIT :n FOR UPDATE SKIP LOCKED) c
          WHERE d.id = c.id
          RETURNING d.id, d.event_id, d.endpoint_id, d.payload, d.attempts
          """)
          .param("lease", config.lease().toMillis() / 1000.0)
          .param("n", config.batch())
          .query((rs, i) -> new Object[] {rs.getLong(1), rs.getString(2), rs.getString(3), rs.getString(4), rs.getInt(5)})
          .list();
      List<Claimed> out = new ArrayList<>();
      for (Object[] r : rows) {
        var ep = jdbc.sql("""
            SELECT url, secret, CASE WHEN previous_secret_expires_at > now() THEN previous_secret END
            FROM endpoint WHERE id = ?
            """).param(r[2]).query((rs, i) -> new String[] {rs.getString(1), rs.getString(2), rs.getString(3)}).single();
        List<String> secrets = ep[2] == null ? List.of(ep[1]) : List.of(ep[1], ep[2]);
        out.add(new Claimed((Long) r[0], (String) r[1], (String) r[2], ep[0], (String) r[3], (Integer) r[4], secrets));
      }
      return out;
    });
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
    int failures = c.attempts() + 1;
    tx.executeWithoutResult(s -> {
      jdbc.sql("INSERT INTO attempt (delivery_id, endpoint_id, status_code, error, duration_ms) VALUES (?, ?, ?, ?, ?)")
          .params(c.id(), c.endpointId(), code, error, ms).update();
      if (ok) {
        jdbc.sql("UPDATE delivery SET status = 'done', attempts = ?, locked_until = NULL WHERE id = ?").params(failures, c.id()).update();
      } else if (failures >= config.maxAttempts()) {
        jdbc.sql("UPDATE delivery SET status = 'dead', attempts = ?, locked_until = NULL WHERE id = ?").params(failures, c.id()).update();
      } else {
        jdbc.sql("UPDATE delivery SET attempts = ?, locked_until = NULL, next_attempt_at = now() + make_interval(secs => ?) WHERE id = ?")
            .params(failures, config.backoff().apply(failures).toMillis() / 1000.0, c.id()).update();
      }
    });
  }
}
