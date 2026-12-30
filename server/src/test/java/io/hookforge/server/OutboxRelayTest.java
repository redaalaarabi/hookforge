package io.hookforge.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class OutboxRelayTest {
  TestDb db;

  @BeforeEach
  void setUp() {
    db = TestDb.reset();
    db.jdbc.sql("CREATE TABLE biz_orders (id text PRIMARY KEY, total int)").update();
  }

  @Test
  void testsRunOnPostgres18() {
    assertThat(TestDb.version(db)).startsWith("18.");
  }

  static Event ev(String id, String type, String entity, long version) {
    return new Event(id, type, entity, version, "{\"id\":\"" + id + "\"}");
  }

  @Test
  void rollbackDropsBothBusinessChangeAndEvent() {
    assertThatThrownBy(() -> db.tx.executeWithoutResult(s -> {
      db.jdbc.sql("INSERT INTO biz_orders VALUES ('o1', 10)").update();
      Outbox.append(db.jdbc, ev("evt_1", "order.created", "o1", 1));
      throw new IllegalStateException("boom");
    })).isInstanceOf(IllegalStateException.class);
    assertThat(db.jdbc.sql("SELECT count(*) FROM biz_orders").query(Long.class).single()).isZero();
    assertThat(db.jdbc.sql("SELECT count(*) FROM outbox").query(Long.class).single()).isZero();
  }

  @Test
  void commitStoresBothAndRelayFansOutOnlyToSubscribedEndpoints() {
    var endpoints = new Endpoints(db.jdbc);
    endpoints.create("all", "http://localhost:1/a");
    endpoints.create("biz_orders-only", "http://localhost:1/b", "order.created");
    endpoints.create("refunds-only", "http://localhost:1/c", "refund.created");
    db.tx.executeWithoutResult(s -> {
      db.jdbc.sql("INSERT INTO biz_orders VALUES ('o1', 10)").update();
      Outbox.append(db.jdbc, ev("evt_1", "order.created", "o1", 1));
    });
    assertThat(new Relay(db.jdbc, db.tx).runOnce(10)).isEqualTo(1);
    assertThat(db.jdbc.sql("SELECT endpoint_id FROM delivery ORDER BY endpoint_id").query(String.class).list())
        .containsExactly("all", "biz_orders-only");
    assertThat(new Relay(db.jdbc, db.tx).runOnce(10)).isZero();
  }

  /** Crash between commit and relay: the relay never ran, a new one still finds the row. */
  @Test
  void eventCommittedBeforeRelayRunsIsNotLost() {
    new Endpoints(db.jdbc).create("e", "http://localhost:1/a");
    for (int i = 0; i < 20; i++) {
      int n = i;
      db.tx.executeWithoutResult(s -> Outbox.append(db.jdbc, ev("evt_" + n, "t", "x" + n, 1)));
    }
    // A relay that fails halfway rolls back completely.
    assertThatThrownBy(() -> db.tx.executeWithoutResult(s -> {
      db.jdbc.sql("UPDATE outbox SET processed_at = now()").update();
      throw new IllegalStateException("crash");
    })).isInstanceOf(IllegalStateException.class);
    new Relay(db.jdbc, db.tx).runOnce(100);
    assertThat(db.jdbc.sql("SELECT count(DISTINCT event_id) FROM delivery").query(Long.class).single()).isEqualTo(20);
  }

  /**
   * Transaction A takes a lower id but commits after transaction B. A cursor on "id > last seen" skips A's row;
   * the SKIP LOCKED claim does not.
   */
  @Test
  void rowThatCommitsLateIsStillDelivered() throws Exception {
    new Endpoints(db.jdbc).create("e", "http://localhost:1/a");
    try (Connection a = db.ds.getConnection(); Connection b = db.ds.getConnection()) {
      a.setAutoCommit(false);
      insert(a, "evt_a"); // gets the lower id, stays uncommitted
      insert(b, "evt_b"); // autocommit, higher id, commits first
      long naiveCursor = 0;
      List<String> naiveSeen = db.jdbc.sql("SELECT event_id FROM outbox WHERE id > ? ORDER BY id").param(naiveCursor).query(String.class).list();
      naiveCursor = db.jdbc.sql("SELECT max(id) FROM outbox").query(Long.class).single();
      assertThat(naiveSeen).containsExactly("evt_b");

      assertThat(new Relay(db.jdbc, db.tx).runOnce(10)).isEqualTo(1); // evt_b only, evt_a is uncommitted
      a.commit();

      List<String> naiveAfter = db.jdbc.sql("SELECT event_id FROM outbox WHERE id > ? ORDER BY id").param(naiveCursor).query(String.class).list();
      assertThat(naiveAfter).as("a cursor would never see evt_a").isEmpty();
      assertThat(new Relay(db.jdbc, db.tx).runOnce(10)).isEqualTo(1);
    }
    assertThat(db.jdbc.sql("SELECT event_id FROM delivery ORDER BY event_id").query(String.class).list()).containsExactly("evt_a", "evt_b");
  }

  private static void insert(Connection c, String eventId) throws Exception {
    try (PreparedStatement ps = c.prepareStatement("INSERT INTO outbox (event_id, event_type, entity_id, entity_version, payload) VALUES (?, 't', 'x', 1, '{}')")) {
      ps.setString(1, eventId);
      ps.executeUpdate();
    }
  }
}
