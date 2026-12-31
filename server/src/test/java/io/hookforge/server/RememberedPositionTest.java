package io.hookforge.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.hookforge.receiver.Range;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Relays and dispatchers remember how far they have read. These tests try to make them skip something. */
class RememberedPositionTest {
  TestDb db;

  @BeforeEach
  void setUp() {
    db = TestDb.reset();
  }

  static void insert(Connection c, String eventId) throws Exception {
    try (PreparedStatement ps = c.prepareStatement("INSERT INTO outbox (event_id, event_type, entity_id, entity_version, payload) VALUES (?, 't', ?, 1, '{}')")) {
      ps.setString(1, eventId);
      ps.setString(2, eventId);
      ps.executeUpdate();
    }
  }

  List<String> delivered() {
    return db.jdbc.sql("SELECT event_id FROM delivery ORDER BY seq").query(String.class).list();
  }

  /** The same relay instance must find rows that commit after it has already passed higher ids. */
  @Test
  void oneRelayFindsRowsThatCommitAfterItHasPassedThem() throws Exception {
    new Endpoints(db.jdbc).create("e", "http://127.0.0.1:1/");
    var relay = new Relay(db.jdbc, db.tx);
    try (Connection early = db.ds.getConnection(); Connection savepoint = db.ds.getConnection(); Connection other = db.ds.getConnection()) {
      early.setAutoCommit(false);
      savepoint.setAutoCommit(false);
      insert(early, "early");
      try (Statement st = savepoint.createStatement()) {
        st.execute("SAVEPOINT s"); // rows written in a subtransaction carry the top-level transaction id
      }
      insert(savepoint, "in-savepoint");
      insert(other, "later-1");
      assertThat(relay.runOnce(10)).isEqualTo(1);
      insert(other, "later-2");
      assertThat(relay.runOnce(10)).isEqualTo(1);
      early.commit();
      insert(other, "later-3");
      assertThat(relay.runOnce(10)).isEqualTo(2);
      savepoint.commit();
      assertThat(relay.runOnce(10)).isEqualTo(1);
    }
    assertThat(delivered()).containsExactly("later-1", "later-2", "early", "later-3", "in-savepoint");
  }

  /** More late rows than fit in one batch: none may be forgotten when a run is cut short. */
  @Test
  void lateRowsBeyondOneBatchAreKept() throws Exception {
    new Endpoints(db.jdbc).create("e", "http://127.0.0.1:1/");
    var relay = new Relay(db.jdbc, db.tx);
    try (Connection a = db.ds.getConnection(); Connection b = db.ds.getConnection()) {
      a.setAutoCommit(false);
      for (int i = 0; i < 25; i++) insert(a, "late-" + i);
      for (int i = 0; i < 25; i++) insert(b, "now-" + i);
      while (relay.runOnce(10) > 0) { /* drain what is visible */ }
      a.commit();
      for (int i = 0; i < 5; i++) insert(b, "after-" + i);
      while (relay.runOnce(10) > 0) { /* drain the late rows and the new ones */ }
    }
    assertThat(delivered()).hasSize(55).doesNotHaveDuplicates();
  }

  @Test
  void twoLongLivedRelaysLoseNothingWhileWritersCommitOutOfOrder() throws Exception {
    new Endpoints(db.jdbc).create("e", "http://127.0.0.1:1/");
    AtomicBoolean stop = new AtomicBoolean();
    List<Thread> relays = new ArrayList<>();
    for (int i = 0; i < 2; i++) {
      var relay = new Relay(db.jdbc, db.tx);
      relays.add(Thread.ofPlatform().start(() -> {
        while (!stop.get()) relay.runOnce(7);
        while (relay.runOnce(7) > 0) { /* final drain by a relay that has been running all along */ }
      }));
    }
    List<Thread> writers = new ArrayList<>();
    for (int w = 0; w < 12; w++) {
      int id = w;
      writers.add(Thread.ofPlatform().start(() -> {
        Random rnd = new Random(id);
        for (int i = 0; i < 150; i++) {
          try (Connection c = db.ds.getConnection()) {
            c.setAutoCommit(false);
            insert(c, "w" + id + "_" + i);
            if (rnd.nextBoolean()) Thread.sleep(rnd.nextInt(15));
            if (rnd.nextInt(10) == 0) c.rollback();
            else c.commit();
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        }
      }));
    }
    for (Thread t : writers) t.join();
    stop.set(true);
    for (Thread t : relays) t.join();
    long committed = db.jdbc.sql("SELECT count(*) FROM outbox").query(Long.class).single();
    assertThat(db.jdbc.sql("SELECT count(*) FROM delivery").query(Long.class).single()).isEqualTo(committed);
    assertThat(db.jdbc.sql("SELECT max(seq) FROM delivery").query(Long.class).single()).isEqualTo(committed);
  }

  /**
   * Three dispatchers (one replaced midway), two relays, failures, dead letters and replays. At every request:
   * one per entity in flight, and no earlier pending delivery that the ordering mode says must go first. At the
   * end nothing is left behind. Checkpoints taken meanwhile must list everything that stayed pending.
   */
  @Test
  void orderingAndCompletenessHoldUnderFailuresReplaysAndRestarts() throws Exception {
    var endpoints = new Endpoints(db.jdbc);
    for (String id : List.of("entity", "endpoint", "none")) endpoints.create(id, "http://x/");
    ConcurrentLinkedQueue<String> violations = new ConcurrentLinkedQueue<>();
    ConcurrentHashMap<String, AtomicInteger> inFlight = new ConcurrentHashMap<>();
    Random rnd = new Random(5);
    ConcurrentHashMap<String, AtomicInteger> requests = new ConcurrentHashMap<>();
    var server = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 256);
    server.setExecutor(java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor());
    server.createContext("/", ex -> {
      int code = 200;
      try {
        String endpoint = ex.getRequestURI().getPath().substring(1);
        var body = Envelope.parse(new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
        long seq = body.path("seq").asLong();
        String entity = body.path("entity_id").asString();
        String key = endpoint + "/" + entity;
        boolean ordered = !endpoint.equals("none");
        if (inFlight.computeIfAbsent(key, k -> new AtomicInteger()).incrementAndGet() > 1 && ordered) violations.add("two in flight " + key);
        try {
          String lane = db.jdbc.sql("SELECT lane FROM delivery WHERE endpoint_id = ? AND seq = ?").params(endpoint, seq).query(String.class).single();
          if (ordered && !lane.equals("replay")) {
            long earlier = db.jdbc.sql("""
                SELECT count(*) FROM delivery WHERE endpoint_id = :ep AND status = 'ready' AND lane <> 'replay' AND seq < :seq
                  AND (:ep = 'endpoint' OR entity_id = :entity)
                """).param("ep", endpoint).param("seq", seq).param("entity", entity).query(Long.class).single();
            if (earlier > 0) violations.add("sent " + key + " seq " + seq + " with " + earlier + " earlier pending");
          }
          Thread.sleep(1);
          int n = requests.computeIfAbsent(endpoint + seq, k -> new AtomicInteger()).incrementAndGet();
          if (entity.equals("x0") && n <= 5) code = 500; // fails often enough to become a dead letter
          else if (Math.floorMod(seq * 31 + n, 9) == 0) code = 500;
        } finally {
          inFlight.get(key).decrementAndGet();
        }
      } catch (Exception e) {
        violations.add(e.toString());
      }
      ex.sendResponseHeaders(code, -1);
      ex.close();
    });
    server.start();
    String base = "http://127.0.0.1:" + server.getAddress().getPort() + "/";
    db.jdbc.sql("UPDATE endpoint SET url = ? || id, max_concurrency = 8, ordering = id").param(base).update();

    var cfg = Cfg.of(Duration.ofSeconds(10), Duration.ofSeconds(5), 4, n -> Duration.ofMillis(5 + 10L * n), 50);
    AtomicBoolean stop = new AtomicBoolean();
    List<Thread> background = new ArrayList<>();
    for (int i = 0; i < 2; i++) {
      var relay = new Relay(db.jdbc, db.tx);
      background.add(Thread.ofPlatform().start(() -> {
        while (!stop.get()) {
          relay.runOnce(9);
          pause(2);
        }
      }));
    }
    var checkpoints = new Checkpoints(db.jdbc);
    // Without a replay in between, "pending before and after" means pending throughout: a finished delivery only
    // becomes pending again through a replay.
    Object noReplay = new Object();
    background.add(Thread.ofPlatform().start(() -> {
      while (!stop.get()) {
        for (String ep : List.of("entity", "endpoint", "none")) {
          String body;
          Set<Long> stayed;
          synchronized (noReplay) {
            Set<Long> before = pending(ep);
            body = checkpoints.body(ep);
            stayed = pending(ep);
            stayed.retainAll(before);
          }
          if (body == null) continue;
          List<Range> ranges = new ArrayList<>();
          for (var r : Envelope.parse(body).path("pending")) ranges.add(new Range(r.get(0).asLong(), r.get(1).asLong()));
          for (long s : stayed) {
            if (ranges.stream().noneMatch(r -> s >= r.from() && s <= r.to())) violations.add("checkpoint of " + ep + " omits pending " + s);
          }
        }
        pause(20);
      }
    }));
    background.add(Thread.ofPlatform().start(() -> {
      Random pick = new Random(9);
      var replay = new Replay(db.jdbc);
      while (!stop.get()) {
        long from = 1 + pick.nextInt(500);
        synchronized (noReplay) {
          replay.redeliver(List.of("entity", "endpoint", "none").get(pick.nextInt(3)), from, from + 3);
        }
        pause(40);
      }
    }));
    List<Dispatcher> dispatchers = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      dispatchers.add(new Dispatcher(db.jdbc, db.tx, cfg));
      dispatchers.getLast().start(Duration.ofMillis(2));
    }

    int events = 600;
    try {
      for (int i = 0; i < events; i++) {
        int k = i;
        db.tx.executeWithoutResult(s -> Outbox.append(db.jdbc, new Event("e" + k, "t", "x" + (k % 3 == 0 ? rnd.nextInt(3) : rnd.nextInt(60)), k + 1, "{}")));
        if (i == events / 2) { // a restart: the new instance starts from nothing
          dispatchers.removeFirst().stop();
          dispatchers.add(new Dispatcher(db.jdbc, db.tx, cfg));
          dispatchers.getLast().start(Duration.ofMillis(2));
        }
        pause(2);
      }
      IsolationTest.waitFor(() -> db.jdbc.sql("SELECT count(*) FROM delivery WHERE status <> 'ready'").query(Long.class).single() >= 3L * events, 90_000);
    } finally {
      stop.set(true);
      for (Thread t : background) t.join();
      IsolationTest.waitFor(() -> db.jdbc.sql("SELECT count(*) FROM delivery WHERE status = 'ready'").query(Long.class).single() == 0, 60_000);
      dispatchers.forEach(Dispatcher::stop);
      server.stop(0);
    }
    assertThat(violations).isEmpty();
    assertThat(db.jdbc.sql("SELECT count(*) FROM delivery WHERE status = 'ready'").query(Long.class).single()).isZero();
    assertThat(db.jdbc.sql("SELECT count(*) FROM delivery").query(Long.class).single()).isEqualTo(3L * events);
    System.out.println("stress test: requests=" + requests.values().stream().mapToInt(AtomicInteger::get).sum()
        + " dead=" + db.jdbc.sql("SELECT count(*) FROM delivery WHERE status = 'dead'").query(Long.class).single());
  }

  Set<Long> pending(String endpoint) {
    return new java.util.HashSet<>(db.jdbc.sql("SELECT seq FROM delivery WHERE endpoint_id = ? AND status = 'ready'").param(endpoint).query(Long.class).list());
  }

  static void pause(long ms) {
    try {
      Thread.sleep(ms);
    } catch (InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }

  @Test
  void theDatabaseRefusesToPutADeliveryBackIntoTheLiveLane() {
    new Endpoints(db.jdbc).create("e", "http://127.0.0.1:1/");
    db.tx.executeWithoutResult(s -> Outbox.append(db.jdbc, new Event("e1", "t", "x", 1, "{}")));
    new Relay(db.jdbc, db.tx).runOnce(10);
    db.jdbc.sql("UPDATE delivery SET status = 'done'").update();
    assertThatThrownBy(() -> db.jdbc.sql("UPDATE delivery SET status = 'ready'").update()).hasMessageContaining("cannot return to the live lane");
    assertThat(db.jdbc.sql("UPDATE delivery SET status = 'ready', lane = 'replay'").update()).isEqualTo(1);
    assertThatThrownBy(() -> db.jdbc.sql("UPDATE delivery SET lane = 'live'").update()).hasMessageContaining("cannot return to the live lane");
  }

  /** V5 on a database that already holds data: pending work is still found and numbering continues. */
  @Test
  void upgradingAPopulatedDatabaseKeepsPendingWorkAndNumbering() throws Exception {
    try (Connection c = db.ds.getConnection(); Statement st = c.createStatement()) {
      st.execute("DROP SCHEMA public CASCADE");
      st.execute("CREATE SCHEMA public");
      for (String file : List.of("V1__outbox.sql", "V2__sequences.sql", "V3__isolation.sql", "V4__orders.sql")) st.execute(sql(file));
      st.execute("INSERT INTO endpoint (id, url, secret) VALUES ('e', 'http://127.0.0.1:1/', 'whsec_eA==')");
      st.execute("INSERT INTO sequence_counter (endpoint_id, lane, last_seq) VALUES ('e', 'live', 41)");
      st.execute("INSERT INTO outbox (event_id, event_type, entity_id, entity_version, payload) VALUES ('old', 't', 'x', 1, '{}')");
      st.execute(sql("V5__flat_claims.sql"));
    }
    assertThat(new Relay(db.jdbc, db.tx).runOnce(10)).isEqualTo(1);
    assertThat(db.jdbc.sql("SELECT seq FROM delivery").query(Long.class).single()).isEqualTo(42L);
  }

  static String sql(String file) throws Exception {
    try (InputStream in = Schema.class.getResourceAsStream("/db/" + file)) {
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    }
  }
}
