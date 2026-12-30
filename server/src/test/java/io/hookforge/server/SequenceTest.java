package io.hookforge.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class SequenceTest {
  TestDb db;

  @BeforeEach
  void setUp() {
    db = TestDb.reset();
    var e = new Endpoints(db.jdbc);
    e.create("a", "http://localhost:1/a");
    e.create("b", "http://localhost:1/b", "type.b");
  }

  void publish(String id, String type) {
    db.tx.executeWithoutResult(s -> Outbox.append(db.jdbc, new Event(id, type, "x", 1, "{}")));
  }

  List<Long> seqs(String endpoint) {
    return db.jdbc.sql("SELECT seq FROM delivery WHERE endpoint_id = ? ORDER BY seq").param(endpoint).query(Long.class).list();
  }

  @Test
  void sequenceIsAssignedAfterFilteringSoUnsubscribedTypesLeaveNoGap() {
    publish("1", "type.a");
    publish("2", "type.b");
    publish("3", "type.a");
    publish("4", "type.b");
    new Relay(db.jdbc, db.tx).runOnce(100);
    assertThat(seqs("a")).containsExactly(1L, 2L, 3L, 4L);
    assertThat(seqs("b")).containsExactly(1L, 2L);
  }

  @Test
  void rolledBackRelayRunLeavesNoGap() {
    for (int i = 0; i < 10; i++) publish("e" + i, "type.b");
    AtomicInteger calls = new AtomicInteger();
    assertThatThrownBy(() -> new Relay(db.jdbc, db.tx, p -> {
      if (calls.incrementAndGet() == 7) throw new IllegalStateException("crash");
    }).runOnce(100)).isInstanceOf(IllegalStateException.class);
    assertThat(seqs("a")).isEmpty();
    new Relay(db.jdbc, db.tx).runOnce(100);
    assertThat(seqs("a")).containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L);
    assertThat(seqs("b")).containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L);
  }

  @Test
  void concurrentRelaysProduceEachSequenceExactlyOnce() throws Exception {
    int events = 400;
    for (int i = 0; i < events; i++) publish("e" + i, "type.b");
    List<Thread> threads = new ArrayList<>();
    for (int t = 0; t < 4; t++) {
      Thread th = Thread.ofPlatform().start(() -> {
        var relay = new Relay(db.jdbc, db.tx);
        while (relay.runOnce(10) > 0) { /* keep claiming */ }
      });
      threads.add(th);
    }
    for (Thread th : threads) th.join();
    List<Long> expected = new ArrayList<>();
    for (long i = 1; i <= events; i++) expected.add(i);
    assertThat(seqs("a")).isEqualTo(expected);
    assertThat(seqs("b")).isEqualTo(expected);
  }

  @Test
  void payloadThatIsNotJsonIsRejectedAtAppend() {
    assertThatThrownBy(() -> db.tx.executeWithoutResult(s -> Outbox.append(db.jdbc, new Event("bad", "t", "x", 1, "not json"))))
        .isInstanceOf(Exception.class);
  }

  @Test
  void checkpointListsHighestAssignedAndPendingRanges() {
    for (int i = 0; i < 6; i++) publish("e" + i, "type.a");
    new Relay(db.jdbc, db.tx).runOnce(100);
    db.jdbc.sql("UPDATE delivery SET status = 'done' WHERE endpoint_id = 'a' AND seq IN (3, 4)").update();
    db.jdbc.sql("UPDATE delivery SET status = 'dead' WHERE endpoint_id = 'a' AND seq = 6").update();
    assertThat(new Checkpoints(db.jdbc).body("a")).isEqualTo("{\"type\":\"hookforge.checkpoint\",\"lane\":\"live\",\"highest_assigned\":6,\"pending\":[[1,2],[5,5]]}");
    assertThat(new Checkpoints(db.jdbc).body("b")).isNull();
  }
}
