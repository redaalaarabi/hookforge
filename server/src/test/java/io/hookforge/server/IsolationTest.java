package io.hookforge.server;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.YearMonth;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class IsolationTest {
  TestDb db;
  final List<TestReceiver> receivers = new ArrayList<>();
  final Dispatcher.Config cfg = Cfg.of(Duration.ofSeconds(5), Duration.ofSeconds(2), 50, n -> Duration.ofHours(1), 50);

  @BeforeEach
  void setUp() {
    db = TestDb.reset();
  }

  @AfterEach
  void tearDown() {
    receivers.forEach(TestReceiver::close);
  }

  TestReceiver endpoint(String id, String ordering, int cap) {
    String secret = new Endpoints(db.jdbc).create(id, "http://x/");
    var rx = new TestReceiver(List.of(secret));
    receivers.add(rx);
    db.jdbc.sql("UPDATE endpoint SET url = ?, ordering = ?, max_concurrency = ? WHERE id = ?").params(rx.url(), ordering, cap, id).update();
    return rx;
  }

  void publish(String eventId, String entity, long version) {
    db.tx.executeWithoutResult(s -> Outbox.append(db.jdbc, new Event(eventId, "t", entity, version, "{}")));
    new Relay(db.jdbc, db.tx).runOnce(1000);
  }

  List<String> sent(TestReceiver rx) {
    synchronized (rx.requests) {
      return rx.requests.stream().map(TestReceiver.Request::webhookId).toList();
    }
  }

  void releaseRetries() {
    db.jdbc.sql("UPDATE delivery SET next_attempt_at = now() WHERE status = 'ready'").update();
  }

  void orderingScenario(TestReceiver rx) {
    rx.responder = r -> r.webhookId().equals("A1") && sent(rx).stream().filter("A1"::equals).count() == 1 ? 500 : 200;
    publish("A1", "A", 1);
    publish("A2", "A", 2);
    publish("B1", "B", 1);
    publish("B2", "B", 2);
    var d = new Dispatcher(db.jdbc, db.tx, cfg);
    for (int i = 0; i < 4; i++) d.runOnce();
  }

  @Test
  void entityFifoBlocksOnlyTheEntityWhoseDeliveryFailed() {
    var rx = endpoint("e", "entity", 8);
    orderingScenario(rx);
    assertThat(sent(rx)).containsExactlyInAnyOrder("A1", "B1", "B2");
    assertThat(sent(rx).indexOf("B1")).isLessThan(sent(rx).indexOf("B2"));
  }

  @Test
  void entityFifoReleasesTheNextEventOnlyAfterTheFailedOneSucceeds() {
    var rx = endpoint("e", "entity", 8);
    rx.responder = r -> r.webhookId().equals("A1") && sent(rx).stream().filter("A1"::equals).count() == 1 ? 500 : 200;
    publish("A1", "A", 1);
    publish("A2", "A", 2);
    var d = new Dispatcher(db.jdbc, db.tx, cfg);
    d.runOnce();
    d.runOnce();
    assertThat(sent(rx)).containsExactly("A1");
    releaseRetries();
    for (int i = 0; i < 4; i++) d.runOnce();
    assertThat(sent(rx)).containsExactly("A1", "A1", "A2");
  }

  @Test
  void endpointFifoBlocksEverythingBehindTheFailure() {
    var rx = endpoint("e", "endpoint", 8);
    orderingScenario(rx);
    assertThat(sent(rx)).containsExactly("A1");
  }

  @Test
  void unorderedModeDoesNotBlock() {
    var rx = endpoint("e", "none", 8);
    orderingScenario(rx);
    assertThat(sent(rx)).containsExactlyInAnyOrder("A1", "A2", "B1", "B2");
  }

  @Test
  void concurrencyCapIsNeverExceeded() {
    var rx = endpoint("e", "none", 2);
    AtomicInteger now = new AtomicInteger(), max = new AtomicInteger();
    rx.responder = r -> {
      int cur = now.incrementAndGet();
      max.accumulateAndGet(cur, Math::max);
      try {
        Thread.sleep(100);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      now.decrementAndGet();
      return 200;
    };
    for (int i = 0; i < 12; i++) publish("e" + i, "x" + i, 1);
    var d = new Dispatcher(db.jdbc, db.tx, cfg);
    d.start(Duration.ofMillis(5));
    try {
      waitFor(() -> done() == 12, 10_000);
    } finally {
      d.stop();
    }
    assertThat(max.get()).isEqualTo(2);
  }

  long done() {
    return db.jdbc.sql("SELECT count(*) FROM delivery WHERE status = 'done'").query(Long.class).single();
  }

  static void waitFor(java.util.function.BooleanSupplier c, long ms) {
    long end = System.currentTimeMillis() + ms;
    while (!c.getAsBoolean() && System.currentTimeMillis() < end) {
      try {
        Thread.sleep(5);
      } catch (InterruptedException e) {
        throw new IllegalStateException(e);
      }
    }
  }

  @Test
  void circuitOpensAfterThresholdProbesOnceThenCloses() throws Exception {
    var rx = endpoint("e", "none", 1);
    rx.responder = r -> 503;
    for (int i = 0; i < 10; i++) publish("e" + i, "x" + i, 1);
    var cfg = new Dispatcher.Config(Duration.ofSeconds(5), Duration.ofSeconds(2), 50, n -> Duration.ofMillis(1), 50, 3, Duration.ofSeconds(1), 100_000);
    var d = new Dispatcher(db.jdbc, db.tx, cfg);
    for (int i = 0; i < 8; i++) {
      d.runOnce();
      Thread.sleep(5);
    }
    assertThat(rx.requests).as("open after 3 failures").hasSize(3);

    Thread.sleep(1100);
    for (int i = 0; i < 3; i++) d.runOnce();
    assertThat(rx.requests).as("one probe while half-open, which failed and reopened").hasSize(4);

    rx.responder = r -> 200;
    Thread.sleep(1100);
    d.runOnce();
    assertThat(db.jdbc.sql("SELECT consecutive_failures FROM endpoint").query(Integer.class).single()).isZero();
    for (int i = 0; i < 20; i++) {
      d.runOnce();
      Thread.sleep(3);
    }
    assertThat(done()).isEqualTo(10);
  }

  @Test
  void clientErrorsOtherThan408And429DoNotTripTheCircuit() {
    var rx = endpoint("e", "none", 1);
    rx.responder = r -> 400;
    for (int i = 0; i < 6; i++) publish("e" + i, "x" + i, 1);
    var cfg = new Dispatcher.Config(Duration.ofSeconds(5), Duration.ofSeconds(2), 50, n -> Duration.ofMillis(1), 50, 3, Duration.ofSeconds(30), 100_000);
    var d = new Dispatcher(db.jdbc, db.tx, cfg);
    for (int i = 0; i < 6; i++) d.runOnce();
    assertThat(db.jdbc.sql("SELECT circuit_open_until IS NULL FROM endpoint").query(Boolean.class).single()).isTrue();
  }

  /** One endpoint hangs. The healthy endpoint must finish well before the hung endpoint's request timeout. */
  @Test
  void hungEndpointDoesNotDelayHealthyEndpoint() {
    var slow = endpoint("slow", "none", 4);
    var ok = endpoint("ok", "none", 4);
    slow.responder = r -> {
      try {
        Thread.sleep(3000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      return 200;
    };
    for (int i = 0; i < 20; i++) publish("e" + i, "x" + i, 1);
    var cfg = Cfg.of(Duration.ofSeconds(5), Duration.ofSeconds(2), 50, n -> Duration.ofHours(1), 50);
    var d = new Dispatcher(db.jdbc, db.tx, cfg);
    long start = System.nanoTime();
    d.start(Duration.ofMillis(5));
    try {
      waitFor(() -> db.jdbc.sql("SELECT count(*) FROM delivery WHERE endpoint_id = 'ok' AND status = 'done'").query(Long.class).single() == 20, 1500);
    } finally {
      long ms = (System.nanoTime() - start) / 1_000_000;
      System.out.println("hung-endpoint test: healthy endpoint finished 20 deliveries in " + ms + " ms while the other endpoint hung");
      assertThat(ms).isLessThan(1500);
      d.stop();
    }
    assertThat(ok.requests).hasSize(20);
    assertThat(db.jdbc.sql("SELECT count(*) FROM delivery WHERE endpoint_id = 'slow' AND status = 'done'").query(Long.class).single()).isZero();
  }

  @Test
  void replayLaneDoesNotBlockNewLiveEventsForTheSameEntity() {
    var rx = endpoint("e", "entity", 8);
    publish("X1", "X", 1);
    publish("X2", "X", 2);
    var d = new Dispatcher(db.jdbc, db.tx, cfg);
    for (int i = 0; i < 4; i++) d.runOnce();
    assertThat(sent(rx)).containsExactly("X1", "X2");

    assertThat(new Replay(db.jdbc).redeliver("e", 1, 1)).containsExactly(1L);
    publish("X3", "X", 3);
    d.runOnce(); // the live event goes first; the replay of the same entity waits until it is no longer in flight
    assertThat(sent(rx).subList(2, sent(rx).size())).containsExactly("X3");
    d.runOnce();
    assertThat(sent(rx).subList(3, 4)).containsExactly("X1");
    assertThat(db.jdbc.sql("SELECT lane FROM delivery WHERE event_id = 'X1'").query(String.class).single()).isEqualTo("replay");
    assertThat(db.jdbc.sql("SELECT lane FROM delivery WHERE event_id = 'X3'").query(String.class).single()).isEqualTo("live");
  }

  @Test
  void failedFirstAttemptMovesDeliveryToRetryLane() {
    var rx = endpoint("e", "entity", 8);
    rx.responder = r -> 500;
    publish("X1", "X", 1);
    new Dispatcher(db.jdbc, db.tx, cfg).runOnce();
    assertThat(db.jdbc.sql("SELECT lane FROM delivery").query(String.class).single()).isEqualTo("retry");
  }

  @Test
  void tokenBucketLimitsRate() {
    long[] t = {0};
    var b = new TokenBucket(10, () -> t[0]);
    assertThat(b.take(100)).isEqualTo(10);
    assertThat(b.take(100)).isZero();
    t[0] += 500_000_000L;
    assertThat(b.take(100)).isEqualTo(5);
    t[0] += 10_000_000_000L;
    assertThat(b.take(100)).as("burst is capped at one second").isEqualTo(10);
  }

  @Test
  void attemptsLandInMonthlyPartitionsAndOldPartitionsCanBeDropped() {
    endpoint("e", "none", 1);
    Partitions.ensureMonth(db.jdbc, YearMonth.of(2030, 1));
    Partitions.ensureMonth(db.jdbc, YearMonth.of(2030, 2));
    db.jdbc.sql("INSERT INTO attempt (delivery_id, endpoint_id, attempted_at, status_code) VALUES (1, 'e', '2030-01-15T00:00:00Z', 200), (2, 'e', '2030-02-15T00:00:00Z', 200)").update();
    assertThat(db.jdbc.sql("SELECT tableoid::regclass::text FROM attempt ORDER BY attempted_at").query(String.class).list())
        .containsExactly("attempt_y2030m01", "attempt_y2030m02");
    assertThat(Partitions.dropBefore(db.jdbc, YearMonth.of(2030, 2))).containsExactly("attempt_y2030m01");
    assertThat(db.jdbc.sql("SELECT count(*) FROM attempt").query(Long.class).single()).isEqualTo(1);
  }

  @Test
  void retentionRemovesOldDoneRowsButKeepsReadyAndDead() {
    endpoint("e", "none", 1);
    publish("a", "x", 1);
    publish("b", "y", 1);
    publish("c", "z", 1);
    db.jdbc.sql("UPDATE delivery SET status = 'done', created_at = now() - interval '2 days' WHERE event_id = 'a'").update();
    db.jdbc.sql("UPDATE delivery SET status = 'dead', created_at = now() - interval '2 days' WHERE event_id = 'b'").update();
    assertThat(Retention.purge(db.jdbc, Duration.ofDays(1))).isEqualTo(1);
    assertThat(db.jdbc.sql("SELECT event_id FROM delivery ORDER BY event_id").query(String.class).list()).containsExactly("b", "c");
  }
}
