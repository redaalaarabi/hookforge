package io.hookforge.server;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class DispatcherTest {
  TestDb db;
  Dispatcher.Config fast = new Dispatcher.Config(Duration.ofMillis(100), Duration.ofSeconds(2), 3, n -> Duration.ofMillis(50), 50);

  @BeforeEach
  void setUp() {
    db = TestDb.reset();
  }

  void publish(int n) {
    for (int i = 0; i < n; i++) {
      int k = i;
      db.tx.executeWithoutResult(s -> Outbox.append(db.jdbc, OutboxRelayTest.ev("evt_" + k, "t", "ent" + k, 1)));
    }
    new Relay(db.jdbc, db.tx).runOnce(10_000);
  }

  String status(String eventId) {
    return db.jdbc.sql("SELECT status FROM delivery WHERE event_id = ?").param(eventId).query(String.class).single();
  }

  @Test
  void deliversSignedRequestWithStableIdAndFreshTimestamp() {
    String secret = new Endpoints(db.jdbc).create("e", "http://x/");
    try (var rx = new TestReceiver(List.of(secret))) {
      db.jdbc.sql("UPDATE endpoint SET url = ?").param(rx.url()).update();
      publish(1);
      assertThat(new Dispatcher(db.jdbc, db.tx, fast).runOnce()).isEqualTo(1);
      assertThat(rx.requests).hasSize(1);
      var r = rx.requests.get(0);
      assertThat(r.signatureValid()).isTrue();
      assertThat(r.webhookId()).isEqualTo("evt_0");
      assertThat(r.body()).isEqualTo("{\"type\":\"t\",\"event_id\":\"evt_0\",\"lane\":\"live\",\"seq\":1,\"entity_id\":\"ent0\",\"entity_version\":1,\"data\":{\"id\":\"evt_0\"}}");
      assertThat(status("evt_0")).isEqualTo("done");
    }
  }

  @Test
  void retriesWithSameWebhookIdThenSucceeds() throws Exception {
    String secret = new Endpoints(db.jdbc).create("e", "http://x/");
    try (var rx = new TestReceiver(List.of(secret))) {
      db.jdbc.sql("UPDATE endpoint SET url = ?").param(rx.url()).update();
      rx.responder = r -> rx.requests.size() < 3 ? 500 : 200;
      publish(1);
      var d = new Dispatcher(db.jdbc, db.tx, fast);
      for (int i = 0; i < 20 && !status("evt_0").equals("done"); i++) {
        d.runOnce();
        Thread.sleep(60);
      }
      assertThat(status("evt_0")).isEqualTo("done");
      assertThat(rx.requests).hasSize(3);
      assertThat(rx.requests.stream().map(TestReceiver.Request::webhookId).collect(Collectors.toSet())).containsExactly("evt_0");
      assertThat(db.jdbc.sql("SELECT count(*) FROM attempt").query(Long.class).single()).isEqualTo(3);
    }
  }

  @Test
  void movesToDeadAfterMaxAttempts() throws Exception {
    String secret = new Endpoints(db.jdbc).create("e", "http://x/");
    try (var rx = new TestReceiver(List.of(secret))) {
      db.jdbc.sql("UPDATE endpoint SET url = ?").param(rx.url()).update();
      rx.responder = r -> 503;
      publish(1);
      var d = new Dispatcher(db.jdbc, db.tx, fast);
      for (int i = 0; i < 20; i++) {
        d.runOnce();
        Thread.sleep(60);
      }
      assertThat(status("evt_0")).isEqualTo("dead");
      assertThat(rx.requests).hasSize(3);
    }
  }

  @Test
  void connectionFailureCountsAsFailedAttempt() {
    new Endpoints(db.jdbc).create("e", "http://127.0.0.1:1/");
    publish(1);
    new Dispatcher(db.jdbc, db.tx, fast).runOnce();
    assertThat(db.jdbc.sql("SELECT attempts FROM delivery").query(Integer.class).single()).isEqualTo(1);
    assertThat(db.jdbc.sql("SELECT error FROM attempt").query(String.class).single()).isNotBlank();
  }

  @Test
  void duringRotationRequestCarriesSignaturesForBothSecrets() {
    var endpoints = new Endpoints(db.jdbc);
    String oldSecret = endpoints.create("e", "http://x/");
    String newSecret = endpoints.rotateSecret("e", Duration.ofHours(1));
    try (var rx = new TestReceiver(List.of(oldSecret))) {
      db.jdbc.sql("UPDATE endpoint SET url = ?").param(rx.url()).update();
      publish(1);
      new Dispatcher(db.jdbc, db.tx, fast).runOnce();
      var r = rx.requests.get(0);
      assertThat(r.signatureValid()).as("old secret still verifies").isTrue();
      assertThat(r.headers().get("webhook-signature").split(" ")).hasSize(2);
      assertThat(io.hookforge.receiver.Signing.verify(List.of(newSecret), r.headers(), r.body(), Duration.ofMinutes(5), java.time.Instant.now())).isTrue();
    }
  }

  /**
   * Simulated crashes: the dispatcher throws from a random fault point 100 times (after claiming, or after the
   * HTTP call but before recording the result). Nothing is lost; some events are delivered more than once.
   * This kills a run inside one JVM; it does not kill an OS process.
   */
  @Test
  void hundredCrashesLoseNothing() throws Exception {
    String secret = new Endpoints(db.jdbc).create("e", "http://x/");
    int events = 200;
    try (var rx = new TestReceiver(List.of(secret))) {
      db.jdbc.sql("UPDATE endpoint SET url = ?").param(rx.url()).update();
      publish(events);
      Random rnd = new Random(42);
      int crashes = 0;
      Dispatcher.Config cfg = new Dispatcher.Config(Duration.ofMillis(50), Duration.ofSeconds(2), 1000, n -> Duration.ofMillis(10), 10);
      while (crashes < 100) {
        var d = new Dispatcher(db.jdbc, db.tx, cfg, point -> {
          if (rnd.nextInt(3) == 0) throw new SimulatedCrash(point);
        });
        try {
          d.runOnce();
        } catch (SimulatedCrash e) {
          crashes++;
        }
      }
      Thread.sleep(100);
      var clean = new Dispatcher(db.jdbc, db.tx, cfg);
      for (int i = 0; i < 100 && clean.runOnce() + pending() > 0; i++) Thread.sleep(60);
      assertThat(crashes).isEqualTo(100);
      assertThat(db.jdbc.sql("SELECT count(*) FROM delivery WHERE status = 'done'").query(Long.class).single()).isEqualTo(events);
      Set<String> received = rx.requests.stream().map(TestReceiver.Request::webhookId).collect(Collectors.toSet());
      assertThat(received).hasSize(events);
      long duplicates = rx.requests.size() - received.size();
      System.out.println("crash-test: events=" + events + " crashes=" + crashes + " requests=" + rx.requests.size() + " duplicates=" + duplicates);
    }
  }

  long pending() {
    return db.jdbc.sql("SELECT count(*) FROM delivery WHERE status = 'ready'").query(Long.class).single();
  }

  static class SimulatedCrash extends RuntimeException {
    SimulatedCrash(String point) {
      super(point);
    }
  }
}
