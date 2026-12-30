package io.hookforge.server;

import static org.assertj.core.api.Assertions.assertThat;

import io.hookforge.receiver.HttpRedelivery;
import io.hookforge.receiver.Range;
import io.hookforge.receiver.Receiver;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Predicate;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class GapRepairTest {
  static final Dispatcher.Config FAST = new Dispatcher.Config(Duration.ofSeconds(5), Duration.ofSeconds(2), 5, n -> Duration.ofMillis(20), 100);

  TestDb db;
  DataSource rxDs;
  Receiver receiver;
  TestReceiver http;
  ApiServer api;
  String secret;
  /** Sequence numbers the fake receiver acknowledges with 200 but drops. Each is dropped once. */
  Predicate<Long> drop = seq -> false;
  Set<Long> dropped = ConcurrentHashMap.newKeySet();
  Set<Long> applied = ConcurrentHashMap.newKeySet();

  @BeforeEach
  void setUp() throws Exception {
    db = TestDb.reset();
    secret = new Endpoints(db.jdbc).create("e", "http://x/");
    rxDs = TestDb.freshDatabase("rx");
    receiver = new Receiver(rxDs, List.of(secret), Duration.ofMinutes(5));
    receiver.createTables();
    http = new TestReceiver(List.of(secret));
    http.responder = req -> {
      try {
        var out = receiver.handle(req.headers(), req.body(), (c, m) -> {
          if (drop.test(m.seq()) && dropped.add(m.seq())) throw new Discard();
          applied.add(m.seq());
        });
        return out == Receiver.Outcome.BAD_SIGNATURE ? 401 : 200;
      } catch (Discard d) {
        return 200; // acknowledged but not processed, nothing recorded
      } catch (Exception e) {
        return 500;
      }
    };
    db.jdbc.sql("UPDATE endpoint SET url = ?").param(http.url()).update();
    api = new ApiServer(db.jdbc, new Replay(db.jdbc), 0);
  }

  @AfterEach
  void tearDown() {
    http.close();
    api.close();
  }

  static class Discard extends Exception {}

  void publish(int n) {
    for (int i = 0; i < n; i++) {
      int k = i;
      db.tx.executeWithoutResult(s -> Outbox.append(db.jdbc, new Event("evt_" + k, "t", "ent" + k, 1, "{\"n\":" + k + "}")));
    }
    new Relay(db.jdbc, db.tx).runOnce(10_000);
  }

  void drain() {
    var d = new Dispatcher(db.jdbc, db.tx, FAST);
    for (int i = 0; i < 50 && d.runOnce() > 0; i++) { /* until nothing is ready */ }
  }

  /** Runs checkpoint, detect, redeliver, dispatch until the receiver reports nothing missing. Returns the rounds used. */
  int repairLoop() throws Exception {
    var redelivery = new HttpRedelivery("http://127.0.0.1:" + api.port(), "e", secret);
    for (int round = 1; round <= 10; round++) {
      new Checkpoints(db.jdbc).sendAll();
      List<Range> asked = receiver.repair("live", redelivery);
      if (asked.isEmpty()) return round - 1;
      drain();
    }
    throw new AssertionError("still missing after 10 rounds: " + receiver.missing("live"));
  }

  @Test
  void receiverThatReturns200AndDropsOnePercentIsDetectedAndRepaired() throws Exception {
    int n = 1000;
    Random rnd = new Random(7);
    Set<Long> toDrop = ConcurrentHashMap.newKeySet();
    for (long s = 1; s <= n; s++) if (rnd.nextInt(100) == 0) toDrop.add(s);
    drop = toDrop::contains;
    publish(n);
    drain();
    assertThat(applied.size()).isEqualTo(n - toDrop.size());
    assertThat(toDrop).isNotEmpty();

    new Checkpoints(db.jdbc).sendAll();
    assertThat(receiver.missing("live").stream().mapToLong(r -> r.to() - r.from() + 1).sum()).isEqualTo(toDrop.size());

    repairLoop();
    assertThat(applied).hasSize(n);
    assertThat(receiver.missing("live")).isEmpty();
  }

  @Test
  void droppingTheFinalEventsIsDetectedByCheckpointAlone() throws Exception {
    int n = 50;
    drop = seq -> seq > n - 10;
    publish(n);
    drain();
    assertThat(applied).hasSize(n - 10);
    // No later event exists, so only the checkpoint can reveal the loss.
    new Checkpoints(db.jdbc).sendAll();
    assertThat(receiver.missing("live")).containsExactly(new Range(n - 9, n));
    repairLoop();
    assertThat(applied).hasSize(n);
  }

  @Test
  void pendingDeliveriesAreNotReportedMissing() throws Exception {
    publish(10);
    http.responder = req -> 500; // nothing delivered, everything stays ready
    var d = new Dispatcher(db.jdbc, db.tx, new Dispatcher.Config(Duration.ofSeconds(5), Duration.ofSeconds(2), 5, n -> Duration.ofHours(1), 100));
    d.runOnce();
    new Checkpoints(db.jdbc).sendAll();
    assertThat(receiver.missing("live")).isEmpty();
  }

  @Test
  void deadLetteredDeliveriesAreReportedMissingAndRepairedAfterRecovery() throws Exception {
    publish(5);
    var real = http.responder;
    http.responder = req -> 500;
    var d = new Dispatcher(db.jdbc, db.tx, new Dispatcher.Config(Duration.ofSeconds(5), Duration.ofSeconds(2), 1, n -> Duration.ofMillis(1), 100));
    d.runOnce();
    assertThat(db.jdbc.sql("SELECT count(*) FROM delivery WHERE status = 'dead'").query(Long.class).single()).isEqualTo(5);
    http.responder = real;
    new Checkpoints(db.jdbc).sendAll();
    assertThat(receiver.missing("live")).containsExactly(new Range(1, 5));
    repairLoop();
    assertThat(applied).hasSize(5);
  }

  @Test
  void redeliveryRequestWithBadSignatureIsRejected() throws Exception {
    publish(3);
    drain();
    var bad = new HttpRedelivery("http://127.0.0.1:" + api.port(), "e", "whsec_" + java.util.Base64.getEncoder().encodeToString("wrong-wrong-wrong-wrong-wrong".getBytes()));
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> bad.request("live", List.of(new Range(1, 3)))).hasMessageContaining("401");
  }
}
