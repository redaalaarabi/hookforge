package io.hookforge.server;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * While another session holds a REPEATABLE READ snapshot, PostgreSQL cannot remove row versions that died after
 * it. The pages a relay run or a claim touches must not grow with the number of deliveries finished since then.
 * Pages are counted with PostgreSQL's per-transaction statistics, so the result does not depend on machine speed.
 */
class LongSnapshotTest {
  static final int EVENTS = 3000;
  TestDb db;

  @BeforeEach
  void setUp() {
    db = TestDb.reset();
  }

  /** Cost of one relay run plus cost of one claim, in pages fetched. */
  record Cost(long relay, long claim) {}

  static class Claimed extends RuntimeException {}

  final class System2 implements AutoCloseable {
    final TestReceiver rx;
    final Relay relay = new Relay(db.jdbc, db.tx);
    final Dispatcher dispatcher;
    volatile boolean measuring;
    int published;

    System2() {
      var endpoints = new Endpoints(db.jdbc);
      String a = endpoints.create("a", "http://x/");
      String b = endpoints.create("b", "http://x/");
      rx = new TestReceiver(List.of(a, b));
      db.jdbc.sql("UPDATE endpoint SET url = ?, max_concurrency = 32").param(rx.url()).update();
      var cfg = Cfg.of(Duration.ofSeconds(30), Duration.ofSeconds(5), 1000, n -> Duration.ofHours(1), 50);
      dispatcher = new Dispatcher(db.jdbc, db.tx, cfg, point -> {
        if (measuring && point.equals("after-claim")) throw new Claimed();
      });
    }

    void publish(int n, String entity) {
      db.tx.executeWithoutResult(s -> {
        for (int i = 0; i < n; i++) {
          int k = published++;
          Outbox.append(db.jdbc, new Event("evt_" + k, "t", entity == null ? "x" + k : entity, k + 1, "{}"));
        }
      });
    }

    void deliverEverything() {
      while (relay.runOnce(200) > 0) { /* fan out */ }
      while (dispatcher.runOnce() > 0) { /* send */ }
    }

    /** Publishes one event and measures relaying it and claiming its deliveries, then rolls both back. */
    Cost measure() {
      publish(1, null);
      measuring = true;
      try {
        return db.tx.execute(status -> {
          long start = pages();
          assertThat(relay.runOnce(200)).isEqualTo(1);
          long relayed = pages();
          try {
            dispatcher.runOnce();
            throw new AssertionError("nothing was claimed");
          } catch (Claimed expected) {
            // the claim ran; stop before sending
          }
          long claimed = pages();
          status.setRollbackOnly();
          return new Cost(relayed - start, claimed - relayed);
        });
      } finally {
        measuring = false;
      }
    }

    long pages() {
      return db.jdbc.sql("""
          SELECT sum(pg_stat_get_xact_blocks_fetched(c.oid))::bigint FROM pg_class c
          WHERE c.relnamespace = 'public'::regnamespace
          """).query(Long.class).single();
    }

    @Override
    public void close() {
      rx.close();
    }
  }

  static Connection openSnapshot(TestDb db) throws Exception {
    Connection c = db.ds.getConnection();
    c.setAutoCommit(false);
    c.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
    try (var st = c.createStatement()) {
      st.execute("SELECT count(*) FROM delivery");
    }
    return c;
  }

  @Test
  void relayAndClaimCostStaysFlatWhileASnapshotBlocksCleanup() throws Exception {
    try (var s = new System2()) {
      s.publish(100, null);
      s.deliverEverything();
      Cost before = s.measure();
      s.deliverEverything();
      try (Connection snapshot = openSnapshot(db)) {
        for (int i = 0; i < EVENTS / 100; i++) {
          s.publish(100, null);
          s.deliverEverything();
        }
        Cost after = s.measure();
        System.out.println("long-snapshot test: pages per relay run " + before.relay() + " -> " + after.relay()
            + ", per claim " + before.claim() + " -> " + after.claim() + " after " + EVENTS + " events");
        snapshot.rollback();
        assertThat(after.relay()).isLessThan(2 * before.relay() + 100);
        assertThat(after.claim()).isLessThan(2 * before.claim() + 100);
      }
    }
  }

  /**
   * Autovacuum analyzes while the queue is empty, so the planner believes the partial indexes on pending rows are
   * tiny. Under a snapshot they are not: they hold an entry for every finished delivery. No statement may pick one
   * for a lookup it does not narrow.
   */
  @Test
  void costStaysFlatWhenStatisticsSayTheQueueIsEmpty() throws Exception {
    db.jdbc.sql("ALTER TABLE delivery SET (autovacuum_enabled = false)").update();
    db.jdbc.sql("ALTER TABLE outbox SET (autovacuum_enabled = false)").update();
    try (var s = new System2()) {
      s.publish(100, null);
      s.deliverEverything();
      db.jdbc.sql("ANALYZE").update();
      Cost before = s.measure();
      s.deliverEverything();
      try (Connection snapshot = openSnapshot(db)) {
        for (int i = 0; i < EVENTS / 100; i++) {
          s.publish(100, null);
          s.deliverEverything();
        }
        db.jdbc.sql("ANALYZE").update();
        Cost after = s.measure();
        System.out.println("long-snapshot test after ANALYZE: pages per relay run " + before.relay() + " -> " + after.relay()
            + ", per claim " + before.claim() + " -> " + after.claim());
        snapshot.rollback();
        assertThat(after.relay()).isLessThan(2 * before.relay() + 100);
        assertThat(after.claim()).isLessThan(2 * before.claim() + 100);
      }
    }
  }

  /** One entity keeps failing, so its later events stay pending while everything else is delivered. */
  @Test
  void costStaysFlatWhenAFailingEntityHasEventsWaiting() throws Exception {
    try (var s = new System2()) {
      s.rx.responder = r -> r.body().contains("\"entity_id\":\"broken\"") ? 500 : 200;
      s.publish(100, null);
      s.publish(5, "broken");
      s.deliverEverything();
      Cost before = s.measure();
      s.deliverEverything();
      try (Connection snapshot = openSnapshot(db)) {
        for (int i = 0; i < EVENTS / 100; i++) {
          s.publish(100, null);
          s.deliverEverything();
        }
        Cost after = s.measure();
        System.out.println("long-snapshot test with a failing entity: pages per relay run " + before.relay() + " -> "
            + after.relay() + ", per claim " + before.claim() + " -> " + after.claim());
        snapshot.rollback();
        assertThat(after.claim()).isLessThan(2 * before.claim() + 100);
      }
    }
  }

  /**
   * An index that holds finished deliveries and can be searched by one of the columns that pending lookups use may
   * serve such a lookup, and the planner sometimes picks it. It then reads every delivery the endpoint ever had.
   * Which plan it picks depends on statistics and index sizes, so this checks that no such index exists rather than
   * waiting for the choice.
   */
  @Test
  void noIndexHoldingFinishedDeliveriesCanServeALookupOfPendingOnes() {
    List<String> offenders = db.jdbc.sql("""
        SELECT DISTINCT c.relname FROM pg_index i
        JOIN pg_class c ON c.oid = i.indexrelid
        JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey::int2[])
        WHERE i.indrelid = 'delivery'::regclass AND i.indpred IS NULL
          AND a.attname IN ('endpoint_id', 'lane', 'seq', 'status', 'entity_id')
        ORDER BY 1
        """).query(String.class).list();
    assertThat(offenders).isEmpty();
  }

  /**
   * A transaction inserting a delivery holds a key-share lock on the endpoint row (the foreign key). That must not
   * make the dispatcher skip the endpoint.
   */
  @Test
  void anUncommittedDeliveryInsertDoesNotStopClaimsForTheEndpoint() throws Exception {
    try (var s = new System2()) {
      s.publish(1, null);
      s.relay.runOnce(10);
      try (Connection writer = db.ds.getConnection()) {
        writer.setAutoCommit(false);
        try (var st = writer.createStatement()) {
          st.execute("""
              INSERT INTO delivery (event_id, endpoint_id, event_type, entity_id, entity_version, payload, seq)
              VALUES ('other', 'a', 't', 'other', 1, '{}', 1000)
              """);
        }
        assertThat(s.dispatcher.runOnce()).as("deliveries for both endpoints").isEqualTo(2);
        writer.rollback();
      }
    }
  }
}
