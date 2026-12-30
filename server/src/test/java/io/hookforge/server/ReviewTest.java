package io.hookforge.server;

import static org.assertj.core.api.Assertions.assertThat;

import io.hookforge.receiver.Signing;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** Tests written while reviewing the code against SPEC.md. Each one targeted a suspected defect. */
class ReviewTest {
  /**
   * Relays that lock sequence counters in a different order can deadlock. Events go to different endpoint
   * subsets, and two relays run at once.
   */
  @Test
  void concurrentRelaysWithDifferentEndpointSubsetsDoNotDeadlock() throws Exception {
    var db = TestDb.reset();
    var eps = new Endpoints(db.jdbc);
    eps.create("a", "http://127.0.0.1:1/", "t1", "t3");
    eps.create("b", "http://127.0.0.1:1/", "t2", "t3");
    eps.create("c", "http://127.0.0.1:1/", "t1", "t2", "t3");
    String[] types = {"t1", "t2", "t3"};
    for (int i = 0; i < 600; i++) {
      int k = i;
      db.tx.executeWithoutResult(s -> Outbox.append(db.jdbc, new Event("e" + k, types[(k * 7) % 3], "x" + k, 1, "{}")));
    }
    AtomicReference<Throwable> failure = new AtomicReference<>();
    List<Thread> ts = new ArrayList<>();
    for (int t = 0; t < 4; t++) {
      ts.add(Thread.ofPlatform().start(() -> {
        var relay = new Relay(db.jdbc, db.tx);
        try {
          while (relay.runOnce(7) > 0) { /* keep claiming */ }
        } catch (Throwable e) {
          failure.compareAndSet(null, e);
        }
      }));
    }
    for (Thread t : ts) t.join();
    assertThat(failure.get()).as("relay failure").isNull();
    for (String ep : List.of("a", "b", "c")) {
      long n = db.jdbc.sql("SELECT count(*) FROM delivery WHERE endpoint_id = ?").param(ep).query(Long.class).single();
      long max = db.jdbc.sql("SELECT max(seq) FROM delivery WHERE endpoint_id = ?").param(ep).query(Long.class).single();
      assertThat(max).as("gapless " + ep).isEqualTo(n);
    }
  }

  /** A receiver must not be able to requeue an unbounded amount of history with one request. */
  @Test
  void signedRedeliverRequestRejectsHugeRanges() throws Exception {
    var db = TestDb.reset();
    String secret = new Endpoints(db.jdbc).create("e", "http://127.0.0.1:1/");
    try (var api = new ApiServer(db.jdbc, new Replay(db.jdbc), 0, null)) {
      assertThat(signedPost(api, secret, "{\"ranges\":[[1,9000000000000000000]],\"dry_run\":false}").statusCode()).isEqualTo(400);
      assertThat(signedPost(api, secret, "{\"ranges\":[[1,10]],\"dry_run\":false}").statusCode()).isEqualTo(200);
      StringBuilder many = new StringBuilder("{\"ranges\":[");
      for (int i = 0; i < 500; i++) many.append(i == 0 ? "" : ",").append("[1,2]");
      assertThat(signedPost(api, secret, many + "],\"dry_run\":false}").statusCode()).isEqualTo(400);
    }
  }

  /** The API must not read an unbounded body before it has checked the signature. */
  @Test
  void oversizedRequestBodyIsRefused() throws Exception {
    var db = TestDb.reset();
    String secret = new Endpoints(db.jdbc).create("e", "http://127.0.0.1:1/");
    try (var api = new ApiServer(db.jdbc, new Replay(db.jdbc), 0, "tok")) {
      String big = "x".repeat(2_000_000);
      assertThat(signedPost(api, secret, big).statusCode()).isEqualTo(413);
      var admin = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + "/api/admin/endpoints/e/replay"))
          .header("authorization", "Bearer tok").POST(HttpRequest.BodyPublishers.ofString(big)).build();
      assertThat(HttpClient.newHttpClient().send(admin, HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(413);
    }
  }

  /** Redelivering something that is currently being sent must not reset or duplicate it. */
  @Test
  void redeliverIgnoresDeliveriesThatAreStillPending() {
    var db = TestDb.reset();
    new Endpoints(db.jdbc).create("e", "http://127.0.0.1:1/");
    db.tx.executeWithoutResult(s -> Outbox.append(db.jdbc, new Event("e1", "t", "x", 1, "{}")));
    new Relay(db.jdbc, db.tx).runOnce(10);
    db.jdbc.sql("UPDATE delivery SET locked_until = now() + interval '1 minute', attempts = 2").update();
    assertThat(new Replay(db.jdbc).redeliver("e", 1, 1)).isEmpty();
    assertThat(db.jdbc.sql("SELECT attempts FROM delivery").query(Integer.class).single()).isEqualTo(2);
  }

  /**
   * Two dispatcher instances share one database. For every entity at most one request is in flight and requests
   * arrive in version order.
   */
  @Test
  void twoDispatchersKeepOneInFlightPerEntityAndOrder() throws Exception {
    var db = TestDb.reset();
    String secret = new Endpoints(db.jdbc).create("e", "http://x/");
    ConcurrentHashMap<String, AtomicInteger> inFlight = new ConcurrentHashMap<>();
    ConcurrentHashMap<String, Long> lastVersion = new ConcurrentHashMap<>();
    AtomicInteger violations = new AtomicInteger();
    try (var rx = new TestReceiver(List.of(secret))) {
      rx.responder = r -> {
        var n = io.hookforge.server.Envelope.parse(r.body());
        String entity = n.path("entity_id").asString();
        long v = n.path("entity_version").asLong();
        if (inFlight.computeIfAbsent(entity, k -> new AtomicInteger()).incrementAndGet() > 1) violations.incrementAndGet();
        Long prev = lastVersion.put(entity, v);
        if (prev != null && prev >= v) violations.incrementAndGet();
        try {
          Thread.sleep(5);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        inFlight.get(entity).decrementAndGet();
        return 200;
      };
      db.jdbc.sql("UPDATE endpoint SET url = ?, max_concurrency = 16").param(rx.url()).update();
      for (int i = 0; i < 400; i++) {
        int k = i;
        db.tx.executeWithoutResult(s -> Outbox.append(db.jdbc, new Event("e" + k, "t", "x" + (k % 8), k / 8 + 1, "{}")));
      }
      new Relay(db.jdbc, db.tx).runOnce(1000);
      var cfg = Cfg.of(Duration.ofSeconds(10), Duration.ofSeconds(5), 5, n -> Duration.ofMillis(10), 20);
      var d1 = new Dispatcher(db.jdbc, db.tx, cfg);
      var d2 = new Dispatcher(db.jdbc, db.tx, cfg);
      d1.start(Duration.ofMillis(1));
      d2.start(Duration.ofMillis(1));
      IsolationTest.waitFor(() -> db.jdbc.sql("SELECT count(*) FROM delivery WHERE status = 'done'").query(Long.class).single() == 400, 30_000);
      d1.stop();
      d2.stop();
      assertThat(db.jdbc.sql("SELECT count(*) FROM delivery WHERE status = 'done'").query(Long.class).single()).isEqualTo(400);
      assertThat(violations.get()).isZero();
    }
  }

  /**
   * Replayed deliveries, two of them for one entity, plus live traffic for the same entity, with two
   * dispatchers. At no time may two requests for that entity be in flight.
   */
  @Test
  void replayNeverPutsTwoRequestsForOneEntityInFlight() throws Exception {
    var db = TestDb.reset();
    String secret = new Endpoints(db.jdbc).create("e", "http://x/");
    AtomicInteger inFlight = new AtomicInteger();
    AtomicInteger max = new AtomicInteger();
    try (var rx = new TestReceiver(List.of(secret))) {
      rx.responder = r -> {
        max.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
        try {
          Thread.sleep(50);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        inFlight.decrementAndGet();
        return 200;
      };
      db.jdbc.sql("UPDATE endpoint SET url = ?, max_concurrency = 8").param(rx.url()).update();
      for (int i = 1; i <= 4; i++) {
        int v = i;
        db.tx.executeWithoutResult(s -> Outbox.append(db.jdbc, new Event("e" + v, "t", "x", v, "{}")));
      }
      new Relay(db.jdbc, db.tx).runOnce(100);
      db.jdbc.sql("UPDATE delivery SET status = 'done' WHERE seq <= 3").update();
      assertThat(new Replay(db.jdbc).redeliver("e", 1, 3)).hasSize(3);
      var cfg = Cfg.of(Duration.ofSeconds(10), Duration.ofSeconds(5), 5, n -> Duration.ofMillis(10), 20);
      var d1 = new Dispatcher(db.jdbc, db.tx, cfg);
      var d2 = new Dispatcher(db.jdbc, db.tx, cfg);
      d1.start(Duration.ofMillis(1));
      d2.start(Duration.ofMillis(1));
      IsolationTest.waitFor(() -> db.jdbc.sql("SELECT count(*) FROM delivery WHERE status = 'done'").query(Long.class).single() == 4, 10_000);
      d1.stop();
      d2.stop();
      assertThat(db.jdbc.sql("SELECT count(*) FROM delivery WHERE status = 'done'").query(Long.class).single()).isEqualTo(4);
      assertThat(max.get()).as("requests in flight for one entity").isEqualTo(1);
    }
  }

  /** The server limits one request to 100 ranges and 10,000 sequences, so the Java client has to split. */
  @Test
  void javaClientRepairsMoreGapsThanOneRequestMayCarry() throws Exception {
    var db = TestDb.reset();
    String secret = new Endpoints(db.jdbc).create("e", "http://127.0.0.1:1/");
    // 12,000 finished deliveries, inserted directly to keep the test fast.
    db.jdbc.sql("""
        INSERT INTO delivery (event_id, endpoint_id, event_type, entity_id, entity_version, payload, seq, status)
        SELECT 'e' || g, 'e', 't', 'x', g, '{}', g, 'done' FROM generate_series(1, 12000) g
        """).update();
    try (var api = new ApiServer(db.jdbc, new Replay(db.jdbc), 0, null)) {
      var client = new io.hookforge.receiver.HttpRedelivery("http://127.0.0.1:" + api.port(), "e", secret);
      List<io.hookforge.receiver.Range> ranges = new ArrayList<>();
      for (long i = 0; i < 150; i++) ranges.add(new io.hookforge.receiver.Range(2 * i + 1, 2 * i + 1)); // 150 separate gaps
      ranges.add(new io.hookforge.receiver.Range(1001, 12000)); // one gap of 11,000
      client.request("live", ranges);
    }
    assertThat(db.jdbc.sql("SELECT count(*) FROM delivery WHERE status = 'ready'").query(Long.class).single()).isEqualTo(150 + 11000);
  }

  /**
   * Just after a large replay is queued, table statistics still say almost nothing is ready. A claim must stay
   * fast then, because live deliveries are claimed in the same transaction.
   */
  @Test
  void claimStaysFastWithALargeReplayBacklogAndStaleStatistics() {
    var db = TestDb.reset();
    new Endpoints(db.jdbc).create("e", "http://127.0.0.1:1/");
    db.jdbc.sql("ALTER TABLE delivery SET (autovacuum_enabled = false)").update();
    db.jdbc.sql("""
        INSERT INTO delivery (event_id, endpoint_id, event_type, entity_id, entity_version, payload, seq, status)
        SELECT 'e' || g, 'e', 't', 'x' || (g % 500), g, '{}', g, 'done' FROM generate_series(1, 10000) g
        """).update();
    db.jdbc.sql("ANALYZE delivery").update();
    assertThat(new Replay(db.jdbc).redeliver("e", 1, 10000)).hasSize(10000);
    List<Long> nanos = new ArrayList<>();
    var d = new Dispatcher(db.jdbc, db.tx, Cfg.of(Duration.ofSeconds(10), Duration.ofSeconds(1), 5, n -> Duration.ofHours(1), 50));
    d.setClaimTimer(nanos::add);
    d.runOnce();
    System.out.println("replay-claim test: claim round took " + nanos.get(0) / 1_000_000 + " ms");
    assertThat(Duration.ofNanos(nanos.get(0))).isLessThan(Duration.ofSeconds(1));
  }

  /** A signature made for one event must not verify with another event's id or a changed timestamp. */
  @Test
  void signatureBindsIdTimestampAndBody() {
    String secret = Endpoints.newSecret();
    long ts = Instant.now().getEpochSecond();
    Map<String, String> h = Signing.headers(List.of(secret), "id1", ts, "body");
    Map<String, String> otherId = new java.util.HashMap<>(h);
    otherId.put("webhook-id", "id2");
    Map<String, String> otherTs = new java.util.HashMap<>(h);
    otherTs.put("webhook-timestamp", Long.toString(ts + 1));
    assertThat(Signing.verify(List.of(secret), otherId, "body", Duration.ofMinutes(5), Instant.now())).isFalse();
    assertThat(Signing.verify(List.of(secret), otherTs, "body", Duration.ofMinutes(5), Instant.now())).isFalse();
  }

  static HttpResponse<String> signedPost(ApiServer api, String secret, String body) throws Exception {
    var h = Signing.headers(List.of(secret), "req_1", Instant.now().getEpochSecond(), body);
    var b = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + "/api/endpoints/e/redeliver")).POST(HttpRequest.BodyPublishers.ofString(body));
    h.forEach(b::header);
    return HttpClient.newHttpClient().send(b.build(), HttpResponse.BodyHandlers.ofString());
  }
}
