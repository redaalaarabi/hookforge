package io.hookforge.server.bench;

import io.hookforge.receiver.HttpRedelivery;
import io.hookforge.receiver.Receiver;
import io.hookforge.server.ApiServer;
import io.hookforge.server.Checkpoints;
import io.hookforge.server.Dispatcher;
import io.hookforge.server.Endpoints;
import io.hookforge.server.Relay;
import io.hookforge.server.Replay;
import io.hookforge.server.TestDb;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import javax.sql.DataSource;

/**
 * Benchmark and fault scenarios. Usage: Bench &lt;scenario&gt; &lt;run&gt;. Writes results/&lt;scenario&gt;-run&lt;run&gt;.json.
 * Every number in a result file is measured by the run that wrote it.
 */
public final class Bench {
  private Bench() {}

  static final List<String> SCENARIOS = List.of("process-kill", "commit-relay-crash", "drop-final-n", "detection-time", "out-of-order-commit", "hung-endpoint", "ordering-modes", "long-snapshot", "replay-live");

  public static void main(String[] args) throws Exception {
    String scenario = args[0];
    int run = Integer.parseInt(args[1]);
    String commit = System.getProperty("bench.commit");
    if (commit == null || commit.isBlank()) throw new IllegalStateException("bench.commit is not set; run through scripts/bench.sh");
    Map<String, Object> params = new LinkedHashMap<>();
    Map<String, Object> metrics;
    try (BenchKit kit = new BenchKit(40)) {
      Map<String, Object> hardware = BenchKit.hardware(kit);
      kit.close();
      metrics = switch (scenario) {
        case "process-kill" -> processKill(params, run);
        case "commit-relay-crash" -> commitRelayCrash(params, run);
        case "drop-final-n" -> dropFinalN(params, run);
        case "detection-time" -> detectionTime(params, run);
        case "out-of-order-commit" -> outOfOrder(params, run);
        case "hung-endpoint" -> hungEndpoint(params, run);
        case "ordering-modes" -> orderingModes(params, run);
        case "long-snapshot" -> longSnapshot(params, run);
        case "replay-live" -> replayLive(params, run);
        default -> throw new IllegalArgumentException("unknown scenario " + scenario + "; one of " + SCENARIOS);
      };
      Map<String, Object> out = new LinkedHashMap<>();
      out.put("scenario", scenario);
      out.put("run", run);
      out.put("commit", commit);
      out.put("finished_at", Instant.now().toString());
      out.put("hardware", hardware);
      out.put("params", params);
      out.put("metrics", metrics);
      Path dir = Path.of(System.getProperty("results.dir", "results"));
      Files.createDirectories(dir);
      Path file = dir.resolve(scenario + "-run" + run + ".json");
      if (System.getProperty("bench.snapshot.phase") != null && scenario.equals("long-snapshot") && Files.exists(file)) {
        // Keep the phase measured by the previous invocation, provided it was measured on the same code and settings.
        var previous = BenchKit.JSON.readTree(Files.readString(file));
        if (previous.path("commit").asString().equals(commit)
            && previous.path("params").path("seconds_per_phase").asInt() == (Integer) params.get("seconds_per_phase")) {
          Map<String, Object> merged = new LinkedHashMap<>();
          previous.path("metrics").propertyNames().forEach(k -> merged.put(k, previous.path("metrics").get(k)));
          merged.putAll(metrics);
          out.put("metrics", merged);
        }
      }
      Files.writeString(file, BenchKit.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(out) + "\n");
      System.out.println("wrote " + file);
    }
    System.exit(0);
  }

  // ---------------------------------------------------------------- helpers

  static void sleep(long ms) {
    try {
      Thread.sleep(ms);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  static double round(double v) {
    return Math.round(v * 100.0) / 100.0;
  }

  static Dispatcher.Config config(Duration lease, Duration timeout, int batch) {
    return new Dispatcher.Config(lease, timeout, 1000, n -> Duration.ofMillis(200), batch, 1_000_000, Duration.ofSeconds(1), 100_000);
  }

  /** Runs fn on a background thread every periodMs until stop is set. */
  static Thread every(long periodMs, AtomicBoolean stop, Runnable fn) {
    return Thread.ofPlatform().daemon().start(() -> {
      while (!stop.get()) {
        try {
          fn.run();
        } catch (RuntimeException e) {
          System.err.println("background task error: " + e);
        }
        sleep(periodMs);
      }
    });
  }

  /** Publishes at a fixed rate until the deadline. The callback creates one event. Returns the number published. */
  static int paced(int perSecond, long durationMs, java.util.function.IntConsumer publish) {
    long start = System.nanoTime();
    int n = 0;
    while ((System.nanoTime() - start) / 1_000_000 < durationMs) {
      long due = start + (long) (n * 1e9 / perSecond);
      long wait = (due - System.nanoTime()) / 1_000_000;
      if (wait > 0) sleep(wait);
      publish.accept(n);
      n++;
    }
    return n;
  }

  static long count(BenchKit kit, String sql) {
    return kit.jdbc.sql(sql).query(Long.class).single();
  }

  static List<Double> latenciesMs(BenchKit kit, String where) {
    return kit.jdbc.sql("SELECT extract(epoch FROM (a.attempted_at - d.created_at)) * 1000 FROM attempt a JOIN delivery d ON d.id = a.delivery_id WHERE a.status_code BETWEEN 200 AND 299 AND " + where)
        .query(Double.class).list();
  }

  static Map<String, Object> summary(List<Double> ms) {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("count", ms.size());
    m.put("p50_ms", round(BenchKit.percentile(ms, 50)));
    m.put("p95_ms", round(BenchKit.percentile(ms, 95)));
    m.put("p99_ms", round(BenchKit.percentile(ms, 99)));
    m.put("max_ms", round(ms.stream().mapToDouble(d -> d).max().orElse(Double.NaN)));
    return m;
  }

  // ---------------------------------------------------------------- scenarios

  /** Kill the dispatcher process with SIGKILL 100 times while it works through a backlog. */
  static Map<String, Object> processKill(Map<String, Object> params, int run) throws Exception {
    int events = 10_000, kills = 100;
    params.put("events", events);
    params.put("kills", kills);
    params.put("kill_signal", "SIGKILL (Process.destroyForcibly)");
    params.put("receiver_delay_ms", 20);
    params.put("lease_seconds", 3);
    params.put("kill_timing", "0 to 100 ms after the new process has claimed deliveries");
    try (BenchKit kit = new BenchKit(20); var rx = new BenchKit.LoadServer()) {
      rx.handler = r -> {
        sleep(20);
        return 200;
      };
      new Endpoints(kit.jdbc).create("e", rx.url("/hook"));
      kit.tx.executeWithoutResult(s -> {
        for (int i = 0; i < events; i++) io.hookforge.server.Outbox.append(kit.jdbc, new io.hookforge.server.Event("evt_" + i, "t", "x" + i, 1, "{}"));
      });
      while (new Relay(kit.jdbc, kit.tx).runOnce(1000) > 0) { /* drain */ }
      Random rnd = new Random(run);
      int killed = 0;
      int killsWithInFlight = 0;
      for (int k = 0; k < kills; k++) {
        java.sql.Timestamp started = kit.jdbc.sql("SELECT clock_timestamp()").query(java.sql.Timestamp.class).single();
        Process p = spawn();
        // Wait until this process has claimed deliveries (after any earlier lease has expired), then kill it.
        long claimDeadline = System.currentTimeMillis() + 30_000;
        while (claimedBy(kit, started) == 0) {
          if (System.currentTimeMillis() > claimDeadline) throw new IllegalStateException("the dispatcher claimed nothing within 30 s");
          sleep(5);
        }
        sleep(rnd.nextInt(101));
        p.destroyForcibly();
        p.waitFor();
        killed++;
        if (claimedBy(kit, started) > 0) killsWithInFlight++; // claimed by this process and never recorded
      }
      long doneAfterKills = count(kit, "SELECT count(*) FROM delivery WHERE status = 'done'");
      Process last = spawn();
      long deadline = System.currentTimeMillis() + 300_000;
      while (count(kit, "SELECT count(*) FROM delivery WHERE status = 'ready'") > 0 && System.currentTimeMillis() < deadline) sleep(200);
      last.destroyForcibly();
      last.waitFor();
      long unique = rx.byWebhookId.size();
      long lost = 0;
      for (int i = 0; i < events; i++) if (!rx.byWebhookId.containsKey("evt_" + i)) lost++;
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("processes_killed", killed);
      m.put("kills_that_left_deliveries_in_flight", killsWithInFlight);
      m.put("deliveries_done_when_kills_ended", doneAfterKills);
      m.put("deliveries_done_at_end", count(kit, "SELECT count(*) FROM delivery WHERE status = 'done'"));
      m.put("events_never_received", lost);
      m.put("requests_received", rx.requests.get());
      m.put("unique_events_received", unique);
      m.put("duplicate_requests", rx.requests.get() - unique);
      m.put("duplicate_rate_percent", round(100.0 * (rx.requests.get() - unique) / unique));
      return m;
    }
  }

  /** Unfinished deliveries leased after the given time: a lease from then on ends later than that time plus 3 s. */
  static long claimedBy(BenchKit kit, java.sql.Timestamp since) {
    return kit.jdbc.sql("SELECT count(*) FROM delivery WHERE status = 'ready' AND locked_until > ?::timestamptz + interval '3 seconds'")
        .param(since).query(Long.class).single();
  }

  static Process spawn() throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    return new ProcessBuilder(java, "-cp", System.getProperty("java.class.path"), DispatcherProcess.class.getName(), TestDb.jdbcUrl())
        .redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
  }

  /**
   * The application commits events and is killed before any relay has seen them; then a relay process is started
   * and killed while it works. Repeated for several rounds, then everything is drained.
   */
  static Map<String, Object> commitRelayCrash(Map<String, Object> params, int run) throws Exception {
    int rounds = 30, perRound = 500, endpoints = 4, batch = 5;
    params.put("rounds", rounds);
    params.put("events_committed_per_round", perRound);
    params.put("endpoints", endpoints);
    params.put("relay_batch", batch);
    params.put("kill_signal", "SIGKILL (Process.destroyForcibly)");
    params.put("relay_killed_after_ms", "0 to 400 after it is ready");
    try (BenchKit kit = new BenchKit(20); var rx = new BenchKit.LoadServer()) {
      Set<String> received = ConcurrentHashMap.newKeySet();
      rx.handler = r -> {
        received.add(r.path() + " " + r.headers().get("webhook-id"));
        return 200;
      };
      for (int i = 0; i < endpoints; i++) new Endpoints(kit.jdbc).create("ep" + i, rx.url("/ep" + i));
      kit.jdbc.sql("UPDATE endpoint SET max_concurrency = 32").update();
      kit.jdbc.sql("CREATE TABLE bench_business (id text PRIMARY KEY)").update();
      Random rnd = new Random(run);
      int publishersKilled = 0, relaysKilled = 0, relaysKilledWithWorkLeft = 0, roundsWhereCommitWasUnrelayed = 0;
      for (int round = 0; round < rounds; round++) {
        long before = count(kit, "SELECT count(*) FROM outbox WHERE processed_at IS NULL");
        Process publisher = start(PublisherProcess.class, "committed", TestDb.jdbcUrl(), Integer.toString(round), Integer.toString(perRound));
        publisher.destroyForcibly();
        publisher.waitFor();
        publishersKilled++;
        if (count(kit, "SELECT count(*) FROM outbox WHERE processed_at IS NULL") == before + perRound) roundsWhereCommitWasUnrelayed++;
        Process relay = start(RelayProcess.class, "ready", TestDb.jdbcUrl(), Integer.toString(batch));
        sleep(rnd.nextInt(401));
        relay.destroyForcibly();
        relay.waitFor();
        relaysKilled++;
        if (count(kit, "SELECT count(*) FROM outbox WHERE processed_at IS NULL") > 0) relaysKilledWithWorkLeft++;
      }
      while (new Relay(kit.jdbc, kit.tx).runOnce(500) > 0) { /* final drain */ }
      var dispatcher = new Dispatcher(kit.jdbc, kit.tx, config(Duration.ofSeconds(30), Duration.ofSeconds(10), 100));
      dispatcher.start(Duration.ofMillis(1));
      long deadline = System.currentTimeMillis() + 600_000;
      while (count(kit, "SELECT count(*) FROM delivery WHERE status = 'ready'") > 0 && System.currentTimeMillis() < deadline) sleep(200);
      dispatcher.stop();
      long committed = count(kit, "SELECT count(*) FROM bench_business");
      long lost = 0;
      for (int i = 0; i < endpoints; i++) {
        for (int round = 0; round < rounds; round++) {
          for (int k = 0; k < perRound; k++) if (!received.contains("/ep" + i + " evt_" + round + "_" + k)) lost++;
        }
      }
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("events_committed", committed);
      m.put("publisher_processes_killed", publishersKilled);
      m.put("rounds_where_all_new_events_were_unrelayed_after_the_commit_crash", roundsWhereCommitWasUnrelayed);
      m.put("relay_processes_killed", relaysKilled);
      m.put("relay_kills_with_outbox_rows_left", relaysKilledWithWorkLeft);
      m.put("deliveries_expected", committed * endpoints);
      m.put("delivery_rows", count(kit, "SELECT count(*) FROM delivery"));
      m.put("deliveries_never_received", lost);
      m.put("endpoints_with_a_sequence_gap_or_repeat", count(kit,
          "SELECT count(*) FROM (SELECT endpoint_id FROM delivery GROUP BY endpoint_id HAVING max(seq) <> count(*) OR count(DISTINCT seq) <> count(*) OR min(seq) <> 1) t"));
      return m;
    }
  }

  /** Starts a helper JVM and returns once it has printed the expected line. */
  static Process start(Class<?> main, String expect, String... args) throws Exception {
    List<String> cmd = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-cp", System.getProperty("java.class.path"), main.getName()));
    cmd.addAll(List.of(args));
    Process p = new ProcessBuilder(cmd).redirectError(ProcessBuilder.Redirect.DISCARD).start();
    var out = new java.io.BufferedReader(new java.io.InputStreamReader(p.getInputStream(), java.nio.charset.StandardCharsets.UTF_8));
    String line;
    while ((line = out.readLine()) != null) {
      if (line.equals(expect)) return p;
    }
    throw new IllegalStateException(main.getSimpleName() + " exited before printing " + expect);
  }

  /** The receiver acknowledges the last N events with 200 and discards them. Nothing is published afterwards. */
  static Map<String, Object> dropFinalN(Map<String, Object> params, int run) throws Exception {
    int events = 1000;
    int[] sizes = {1, 10, 100};
    params.put("events_per_case", events);
    params.put("final_events_discarded", "1, 10 and 100");
    params.put("events_published_after_the_discarded_ones", 0);
    Map<String, Object> m = new LinkedHashMap<>();
    for (int n : sizes) {
      try (BenchKit kit = new BenchKit(30); var rx = new BenchKit.LoadServer();
           var api = new ApiServer(kit.jdbc, new Replay(kit.jdbc), 0, null)) {
        DataSource rxDs = BenchKit.freshPool("rx_final_" + n, 10);
        String secret = new Endpoints(kit.jdbc).create("e", rx.url("/hook"));
        var receiver = new Receiver(rxDs, List.of(secret), Duration.ofMinutes(5));
        receiver.createTables();
        AtomicBoolean discarding = new AtomicBoolean(true);
        AtomicInteger applied = new AtomicInteger();
        AtomicInteger discarded = new AtomicInteger();
        rx.handler = r -> {
          try {
            receiver.handle(r.headers(), r.body(), (c, msg) -> {
              if (discarding.get() && msg.seq() > events - n) {
                discarded.incrementAndGet();
                throw new IllegalStateException("discard");
              }
              applied.incrementAndGet();
            });
            return 200;
          } catch (IllegalStateException e) {
            return 200; // acknowledged, not processed
          } catch (Exception e) {
            return 500;
          }
        };
        for (int i = 0; i < events; i++) kit.publish("evt_" + i, "t", "x" + i, 1);
        var relay = new Relay(kit.jdbc, kit.tx);
        while (relay.runOnce(500) > 0) { /* drain */ }
        var dispatcher = new Dispatcher(kit.jdbc, kit.tx, config(Duration.ofSeconds(30), Duration.ofSeconds(10), 100));
        while (dispatcher.runOnce() > 0) { /* drain */ }
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("events_published", events);
        s.put("events_discarded", discarded.get());
        s.put("applied_before_checkpoint", applied.get());
        s.put("missing_reported_before_checkpoint", size(receiver.missing("live")));
        long t0 = System.nanoTime();
        new Checkpoints(kit.jdbc).sendAll();
        var missing = receiver.missing("live");
        s.put("checkpoint_send_and_compute_ms", round((System.nanoTime() - t0) / 1e6));
        long hit = 0, falsePositives = 0;
        for (var r : missing) {
          for (long seq = r.from(); seq <= r.to(); seq++) {
            if (seq > events - n) hit++; else falsePositives++;
          }
        }
        s.put("discarded_events_reported_missing_after_one_checkpoint", hit);
        s.put("false_positives", falsePositives);
        discarding.set(false);
        receiver.repair("live", new HttpRedelivery("http://127.0.0.1:" + api.port(), "e", secret));
        while (dispatcher.runOnce() > 0) { /* drain */ }
        s.put("applied_after_repair", applied.get());
        s.put("missing_after_repair", size(receiver.missing("live")));
        m.put("final_" + n, s);
      }
    }
    return m;
  }

  static long size(List<io.hookforge.receiver.Range> ranges) {
    return ranges.stream().mapToLong(r -> r.to() - r.from() + 1).sum();
  }

  /** Receiver acknowledges with 200 and silently discards about 1%. Measures time until the checkpoint reveals each one. */
  static Map<String, Object> detectionTime(Map<String, Object> params, int run) throws Exception {
    int rate = 200, seconds = 25;
    params.put("publish_rate_per_second", rate);
    params.put("publish_seconds", seconds);
    params.put("discard_percent", 1);
    params.put("checkpoint_interval_seconds", 1);
    params.put("repair_interval_seconds", 1);
    params.put("detection_time_definition", "from the moment the receiver discards an event to the moment the receiver has stored the next checkpoint and computed it as missing");
    try (BenchKit kit = new BenchKit(30)) {
      DataSource rxDs = BenchKit.freshPool("rx_detect", 10);
      String secret = new Endpoints(kit.jdbc).create("e", "http://x/");
      var receiver = new Receiver(rxDs, List.of(secret), Duration.ofMinutes(5));
      receiver.createTables();
      Random rnd = new Random(run);
      Set<Long> discarded = ConcurrentHashMap.newKeySet();
      ConcurrentHashMap<Long, Long> discardNanos = new ConcurrentHashMap<>();
      AtomicInteger applied = new AtomicInteger();
      try (var rx = new BenchKit.LoadServer(); var api = new ApiServer(kit.jdbc, new Replay(kit.jdbc), 0, null)) {
        ConcurrentHashMap<Long, Long> detectedNanos = new ConcurrentHashMap<>();
        rx.handler = r -> {
          try {
            var outcome = receiver.handle(r.headers(), r.body(), (c, m) -> {
              boolean first = !discarded.contains(m.seq());
              if (first && rnd.nextInt(100) == 0) {
                discarded.add(m.seq());
                discardNanos.put(m.seq(), System.nanoTime());
                throw new IllegalStateException("discard");
              }
              applied.incrementAndGet();
            });
            if (outcome == Receiver.Outcome.CHECKPOINT) {
              // Detection time ends when the checkpoint has been stored and the missing ranges computed from it.
              var ranges = receiver.missing("live");
              long now = System.nanoTime();
              for (long seq : discarded) for (var rg : ranges) if (seq >= rg.from() && seq <= rg.to()) detectedNanos.putIfAbsent(seq, now);
            }
            return 200;
          } catch (IllegalStateException e) {
            return 200; // acknowledged, not processed
          } catch (Exception e) {
            return 500;
          }
        };
        kit.jdbc.sql("UPDATE endpoint SET url = ?").param(rx.url("/hook")).update();
        var dispatcher = new Dispatcher(kit.jdbc, kit.tx, config(Duration.ofSeconds(10), Duration.ofSeconds(5), 50));
        var relay = new Relay(kit.jdbc, kit.tx);
        var checkpoints = new Checkpoints(kit.jdbc);
        var redelivery = new HttpRedelivery("http://127.0.0.1:" + api.port(), "e", secret);
        AtomicBoolean stop = new AtomicBoolean();
        List<Thread> bg = List.of(
            every(50, stop, () -> relay.runOnce(500)),
            every(1000, stop, checkpoints::sendAll),
            every(1000, stop, () -> {
              try {
                receiver.repair("live", redelivery);
              } catch (Exception e) {
                throw new IllegalStateException(e);
              }
            }));
        dispatcher.start(Duration.ofMillis(10));
        long t0 = System.nanoTime();
        int published = paced(rate, seconds * 1000L, i -> kit.publish("evt_" + i, "t", "x" + i, 1));
        long publishedAt = System.nanoTime();
        long deadline = System.currentTimeMillis() + 90_000;
        while (applied.get() < published && System.currentTimeMillis() < deadline) sleep(100);
        long repairedAt = System.nanoTime();
        sleep(1200); // let the detector see the final state
        stop.set(true);
        dispatcher.stop();
        for (Thread t : bg) t.join();
        List<Double> det = new ArrayList<>();
        for (var e : detectedNanos.entrySet()) det.add((e.getValue() - discardNanos.get(e.getKey())) / 1e6);
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("events_published", published);
        m.put("events_discarded_silently", discarded.size());
        m.put("discards_detected", detectedNanos.size());
        m.put("events_applied_at_end", applied.get());
        m.put("all_repaired", applied.get() == published && receiver.missing("live").isEmpty());
        m.put("detection_p50_ms", round(BenchKit.percentile(det, 50)));
        m.put("detection_p95_ms", round(BenchKit.percentile(det, 95)));
        m.put("detection_max_ms", round(det.stream().mapToDouble(d -> d).max().orElse(Double.NaN)));
        m.put("seconds_from_last_publish_to_all_applied", round((repairedAt - publishedAt) / 1e9));
        return m;
      }
    }
  }

  /** Writers commit out of order. A cursor on id loses rows; the relay does not. */
  static Map<String, Object> outOfOrder(Map<String, Object> params, int run) throws Exception {
    int writers = 16, perWriter = 500;
    params.put("writer_threads", writers);
    params.put("events_per_writer", perWriter);
    params.put("random_delay_before_commit_ms", "0 to 20");
    try (BenchKit kit = new BenchKit(40)) {
      new Endpoints(kit.jdbc).create("e", "http://127.0.0.1:1/");
      AtomicBoolean stop = new AtomicBoolean();
      Set<String> naiveSeen = ConcurrentHashMap.newKeySet();
      long[] cursor = {0};
      Thread naive = every(2, stop, () -> {
        var rows = kit.jdbc.sql("SELECT id, event_id FROM outbox WHERE id > ? ORDER BY id").param(cursor[0]).query((rs, i) -> new Object[] {rs.getLong(1), rs.getString(2)}).list();
        for (Object[] r : rows) {
          naiveSeen.add((String) r[1]);
          cursor[0] = Math.max(cursor[0], (Long) r[0]);
        }
      });
      var relay = new Relay(kit.jdbc, kit.tx);
      Thread ours = every(2, stop, () -> relay.runOnce(200));
      List<Thread> ws = new ArrayList<>();
      for (int w = 0; w < writers; w++) {
        int id = w;
        ws.add(Thread.ofPlatform().start(() -> {
          Random rnd = new Random(run * 1000L + id);
          for (int i = 0; i < perWriter; i++) {
            try (Connection c = kit.ds.getConnection()) {
              c.setAutoCommit(false);
              try (var ps = c.prepareStatement("INSERT INTO outbox (event_id, event_type, entity_id, entity_version, payload) VALUES (?, 't', 'x', 1, '{}')")) {
                ps.setString(1, "w" + id + "_" + i);
                ps.executeUpdate();
              }
              sleep(rnd.nextInt(21));
              c.commit();
            } catch (java.sql.SQLException e) {
              throw new IllegalStateException(e);
            }
          }
        }));
      }
      for (Thread t : ws) t.join();
      sleep(500);
      stop.set(true);
      naive.join();
      ours.join();
      while (relay.runOnce(1000) > 0) { /* final drain */ }
      long total = (long) writers * perWriter;
      long oursSeen = count(kit, "SELECT count(DISTINCT event_id) FROM delivery");
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("events_committed", total);
      m.put("cursor_reader_saw", naiveSeen.size());
      m.put("cursor_reader_lost", total - naiveSeen.size());
      m.put("relay_saw", oursSeen);
      m.put("relay_lost", total - oursSeen);
      return m;
    }
  }

  /** 200 endpoints, one of which hangs. Healthy endpoints' latency is compared with a run where nothing hangs. */
  static Map<String, Object> hungEndpoint(Map<String, Object> params, int run) throws Exception {
    int endpoints = 200, rate = 300, seconds = 30, hangSeconds = 30;
    params.put("endpoints", endpoints);
    params.put("events_per_second", rate);
    params.put("seconds", seconds);
    params.put("share_of_traffic_to_hung_endpoint_percent", 30);
    params.put("hang_seconds", hangSeconds);
    params.put("request_timeout_seconds", 10);
    params.put("circuit_breaker", "default settings: opens after 5 consecutive failures");
    params.put("warm_up", "10 seconds of the same load with nothing hanging, discarded");
    Map<String, Object> m = new LinkedHashMap<>();
    for (String phase : new String[] {"warm_up", "baseline", "with_hung_endpoint"}) {
      boolean hang = phase.equals("with_hung_endpoint");
      int duration = phase.equals("warm_up") ? 10 : seconds;
      try (BenchKit kit = new BenchKit(40); var rx = new BenchKit.LoadServer()) {
        rx.handler = r -> {
          if (hang && r.path().equals("/ep_000")) sleep(hangSeconds * 1000L);
          return 200;
        };
        var eps = new Endpoints(kit.jdbc);
        for (int i = 0; i < endpoints; i++) {
          String id = String.format("ep_%03d", i);
          eps.create(id, rx.url("/" + id), String.format("t_%03d", i));
        }
        var dispatcher = new Dispatcher(kit.jdbc, kit.tx, new Dispatcher.Config(Duration.ofSeconds(30), Duration.ofSeconds(10), 1000, n -> Duration.ofSeconds(5), 50, 5, Duration.ofSeconds(30), 100_000));
        var relay = new Relay(kit.jdbc, kit.tx);
        AtomicBoolean stop = new AtomicBoolean();
        Thread relayThread = every(20, stop, () -> relay.runOnce(500));
        dispatcher.start(Duration.ofMillis(5));
        Random rnd = new Random(run);
        int published = paced(rate, duration * 1000L, i -> {
          int target = rnd.nextInt(100) < 30 ? 0 : 1 + rnd.nextInt(endpoints - 1);
          kit.publish("evt_" + i, String.format("t_%03d", target), "x" + i, 1);
        });
        sleep(3000);
        List<Double> healthy = latenciesMs(kit, "d.endpoint_id <> 'ep_000'");
        long healthyTotal = count(kit, "SELECT count(*) FROM delivery WHERE endpoint_id <> 'ep_000'");
        long healthyDone = count(kit, "SELECT count(*) FROM delivery WHERE endpoint_id <> 'ep_000' AND status = 'done'");
        long hungDone = count(kit, "SELECT count(*) FROM delivery WHERE endpoint_id = 'ep_000' AND status = 'done'");
        stop.set(true);
        dispatcher.stop();
        relayThread.join();
        Map<String, Object> s = summary(healthy);
        s.put("events_published", published);
        s.put("healthy_deliveries", healthyTotal);
        s.put("healthy_deliveries_done", healthyDone);
        s.put("hung_endpoint_deliveries_done", hungDone);
        s.put("hung_endpoint_circuit", kit.jdbc.sql("SELECT CASE WHEN circuit_open_until IS NULL THEN 'closed' ELSE 'open or half-open' END FROM endpoint WHERE id = 'ep_000'").query(String.class).single());
        if (!phase.equals("warm_up")) m.put(phase, s);
      }
    }
    @SuppressWarnings("unchecked")
    double base = ((Number) ((Map<String, Object>) m.get("baseline")).get("p99_ms")).doubleValue();
    @SuppressWarnings("unchecked")
    double hung = ((Number) ((Map<String, Object>) m.get("with_hung_endpoint")).get("p99_ms")).doubleValue();
    m.put("healthy_p99_ratio_hung_over_baseline", round(hung / base));
    return m;
  }

  /** Same load under three ordering modes. */
  static Map<String, Object> orderingModes(Map<String, Object> params, int run) throws Exception {
    int endpoints = 4, events = 5000, entities = 500;
    params.put("endpoints", endpoints);
    params.put("events", events);
    params.put("deliveries", endpoints * events);
    params.put("entities", entities);
    params.put("receiver_delay_ms", 2);
    params.put("max_concurrency_per_endpoint", 8);
    params.put("method", "all events are committed and fanned out first, then the dispatcher drains the backlog; latency is time from drain start to a successful attempt");
    params.put("warm_up", "one unordered pass, discarded");
    Map<String, Object> m = new LinkedHashMap<>();
    for (String label : new String[] {"warm_up", "none", "entity", "endpoint"}) {
      String mode = label.equals("warm_up") ? "none" : label;
      try (BenchKit kit = new BenchKit(40); var rx = new BenchKit.LoadServer()) {
        rx.handler = r -> {
          sleep(2);
          return 200;
        };
        var eps = new Endpoints(kit.jdbc);
        for (int i = 0; i < endpoints; i++) eps.create("ep" + i, rx.url("/ep" + i));
        kit.jdbc.sql("UPDATE endpoint SET ordering = ?, max_concurrency = 8").param(mode).update();
        kit.tx.executeWithoutResult(s -> {
          for (int i = 0; i < events; i++) io.hookforge.server.Outbox.append(kit.jdbc, new io.hookforge.server.Event("evt_" + i, "t", "x" + (i % entities), i / entities + 1, "{}"));
        });
        while (new Relay(kit.jdbc, kit.tx).runOnce(1000) > 0) { /* drain */ }
        var dispatcher = new Dispatcher(kit.jdbc, kit.tx, config(Duration.ofSeconds(30), Duration.ofSeconds(10), 50));
        Instant t0 = Instant.now();
        long n0 = System.nanoTime();
        dispatcher.start(Duration.ofMillis(1));
        long total = (long) endpoints * events;
        while (count(kit, "SELECT count(*) FROM delivery WHERE status = 'done'") < total && (System.nanoTime() - n0) / 1e9 < 600) sleep(50);
        double secs = (System.nanoTime() - n0) / 1e9;
        dispatcher.stop();
        List<Double> lat = kit.jdbc.sql("SELECT extract(epoch FROM (attempted_at - ?::timestamptz)) * 1000 FROM attempt WHERE status_code = 200")
            .param(java.sql.Timestamp.from(t0)).query(Double.class).list();
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("deliveries_done", count(kit, "SELECT count(*) FROM delivery WHERE status = 'done'"));
        s.put("seconds", round(secs));
        s.put("deliveries_per_second", round(total / secs));
        s.put("p99_ms", round(BenchKit.percentile(lat, 99)));
        s.put("p50_ms", round(BenchKit.percentile(lat, 50)));
        if (!label.equals("warm_up")) m.put(label, s);
      }
    }
    return m;
  }

  /** An open REPEATABLE READ transaction holds back vacuum while the system runs under load. Compared with a control run. */
  static Map<String, Object> longSnapshot(Map<String, Object> params, int run) throws Exception {
    int seconds = Integer.getInteger("bench.snapshot.seconds", 900);
    String onlyPhase = System.getProperty("bench.snapshot.phase"); // "control", "open", or null for both
    int endpoints = 10, rate = 50;
    params.put("seconds_per_phase", seconds);
    params.put("endpoints", endpoints);
    params.put("events_per_second", rate);
    params.put("deliveries_per_second", endpoints * rate);
    Map<String, Object> m = new LinkedHashMap<>();
    for (boolean open : new boolean[] {false, true}) {
      if (onlyPhase != null && open != onlyPhase.equals("open")) continue;
      try (BenchKit kit = new BenchKit(40); var rx = new BenchKit.LoadServer()) {
        var eps = new Endpoints(kit.jdbc);
        for (int i = 0; i < endpoints; i++) eps.create("ep" + i, rx.url("/ep" + i));
        ConcurrentLinkedQueue<Double> claimMs = new ConcurrentLinkedQueue<>();
        var dispatcher = new Dispatcher(kit.jdbc, kit.tx, config(Duration.ofSeconds(30), Duration.ofSeconds(10), 50));
        dispatcher.setClaimTimer(n -> claimMs.add(n / 1e6));
        var relay = new Relay(kit.jdbc, kit.tx);
        AtomicBoolean stop = new AtomicBoolean();
        Thread relayThread = every(20, stop, () -> relay.runOnce(500));
        Connection snapshot = null;
        if (open) {
          snapshot = kit.ds.getConnection();
          snapshot.setAutoCommit(false);
          snapshot.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
          try (var st = snapshot.createStatement()) {
            st.execute("SELECT count(*) FROM delivery");
          }
        }
        dispatcher.start(Duration.ofMillis(5));
        paced(rate, seconds * 1000L, i -> kit.publish("evt_" + i, "t", "x" + i, 1));
        sleep(2000);
        stop.set(true);
        dispatcher.stop();
        relayThread.join();
        List<Double> lat = latenciesMs(kit, "true");
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("claim_round_p50_ms", round(BenchKit.percentile(new ArrayList<>(claimMs), 50)));
        s.put("claim_round_p99_ms", round(BenchKit.percentile(new ArrayList<>(claimMs), 99)));
        s.put("claim_rounds", claimMs.size());
        s.put("delivery_latency", summary(lat));
        s.put("deliveries_not_done_at_end", count(kit, "SELECT count(*) FROM delivery WHERE status <> 'done'"));
        s.put("events_not_relayed_at_end", count(kit, "SELECT count(*) FROM outbox WHERE processed_at IS NULL"));
        for (String table : new String[] {"delivery", "outbox", "attempt_default", "endpoint", "sequence_counter"}) {
          var row = kit.jdbc.sql("SELECT n_dead_tup, n_live_tup, pg_total_relation_size(relid), COALESCE(autovacuum_count, 0) FROM pg_stat_user_tables WHERE relname = ?")
              .param(table).query((rs, i) -> new long[] {rs.getLong(1), rs.getLong(2), rs.getLong(3), rs.getLong(4)}).single();
          Map<String, Object> t = new LinkedHashMap<>();
          t.put("dead_tuples", row[0]);
          t.put("live_tuples", row[1]);
          t.put("total_size_bytes", row[2]);
          t.put("autovacuum_runs", row[3]);
          s.put("table_" + table, t);
        }
        if (snapshot != null) {
          snapshot.rollback();
          snapshot.close();
        }
        m.put(open ? "with_open_repeatable_read_transaction" : "control", s);
      }
    }
    return m;
  }

  /** Replay 10,000 deliveries while live traffic continues. */
  static Map<String, Object> replayLive(Map<String, Object> params, int run) throws Exception {
    int seeded = 10_000, entities = 500, liveRate = 100, baselineSeconds = 30, replaySeconds = 40, replayRate = 500;
    params.put("seeded_events", seeded);
    params.put("entities", entities);
    params.put("live_events_per_second", liveRate);
    params.put("baseline_seconds", baselineSeconds);
    params.put("seconds_with_replay_running", replaySeconds);
    params.put("replay_rate_limit_per_second", replayRate);
    params.put("seed_phase_discard_percent", 10);
    try (BenchKit kit = new BenchKit(40)) {
      DataSource rxDs = BenchKit.freshPool("rx_replay", 20);
      String secret = new Endpoints(kit.jdbc).create("r", "http://x/");
      try (var c = rxDs.getConnection(); var st = c.createStatement()) {
        st.execute("CREATE TABLE IF NOT EXISTS state (entity text PRIMARY KEY, version bigint NOT NULL)");
      }
      var receiver = new Receiver(rxDs, List.of(secret), Duration.ofMinutes(5));
      receiver.createTables();
      AtomicLong staleOverwrites = new AtomicLong();
      AtomicBoolean seeding = new AtomicBoolean(true);
      ConcurrentHashMap<String, AtomicInteger> outcomes = new ConcurrentHashMap<>();
      Random dropRnd = new Random(run);
      try (var rx = new BenchKit.LoadServer()) {
        rx.handler = r -> {
          try {
            var out = receiver.handle(r.headers(), r.body(), (c, m) -> {
              if (seeding.get() && dropRnd.nextInt(10) == 0) throw new IllegalStateException("discard");
              try (var ps = c.prepareStatement("SELECT version FROM state WHERE entity = ?")) {
                ps.setString(1, m.entityId());
                var rs = ps.executeQuery();
                if (rs.next() && rs.getLong(1) > m.entityVersion()) staleOverwrites.incrementAndGet();
              }
              try (var ps = c.prepareStatement("INSERT INTO state (entity, version) VALUES (?, ?) ON CONFLICT (entity) DO UPDATE SET version = EXCLUDED.version")) {
                ps.setString(1, m.entityId());
                ps.setLong(2, m.entityVersion());
                ps.executeUpdate();
              }
            });
            outcomes.computeIfAbsent(out.name(), k -> new AtomicInteger()).incrementAndGet();
            return 200;
          } catch (IllegalStateException e) {
            return 200;
          } catch (Exception e) {
            return 500;
          }
        };
        kit.jdbc.sql("UPDATE endpoint SET url = ?, max_concurrency = 16").param(rx.url("/hook")).update();
        var dispatcher = new Dispatcher(kit.jdbc, kit.tx, new Dispatcher.Config(Duration.ofSeconds(30), Duration.ofSeconds(10), 1000, n -> Duration.ofMillis(200), 100, 1_000_000, Duration.ofSeconds(1), replayRate));
        var relay = new Relay(kit.jdbc, kit.tx);
        AtomicBoolean stop = new AtomicBoolean();
        Thread relayThread = every(20, stop, () -> relay.runOnce(500));

        // Seed: 10,000 events, 10% acknowledged but not applied.
        kit.tx.executeWithoutResult(s -> {
          for (int i = 0; i < seeded; i++) io.hookforge.server.Outbox.append(kit.jdbc, new io.hookforge.server.Event("seed_" + i, "t", "x" + (i % entities), i / entities + 1, "{}"));
        });
        dispatcher.start(Duration.ofMillis(5));
        long deadline = System.currentTimeMillis() + 300_000;
        while (count(kit, "SELECT count(*) FROM delivery WHERE status = 'done'") < seeded && System.currentTimeMillis() < deadline) sleep(100);
        seeding.set(false);
        outcomes.clear();

        long[] versions = new long[entities];
        for (int e = 0; e < entities; e++) versions[e] = seeded / entities;
        Random rnd = new Random(run + 1);
        // Baseline live traffic.
        Instant baselineStart = Instant.now();
        paced(liveRate, baselineSeconds * 1000L, i -> {
          int e = rnd.nextInt(entities);
          kit.publish("live_a_" + i, "t", "x" + e, ++versions[e]);
        });
        Instant baselineEnd = Instant.now();
        // Replay everything seeded while live traffic continues.
        long replayStartNanos = System.nanoTime();
        int queued = new Replay(kit.jdbc).redeliver("r", 1, seeded).size();
        Instant replayStart = Instant.now();
        AtomicLong replayDoneNanos = new AtomicLong();
        Thread replayWatch = Thread.ofPlatform().daemon().start(() -> {
          while (count(kit, "SELECT count(*) FROM delivery WHERE status = 'ready' AND lane = 'replay'") > 0) sleep(100);
          replayDoneNanos.set(System.nanoTime());
        });
        paced(liveRate, replaySeconds * 1000L, i -> {
          int e = rnd.nextInt(entities);
          kit.publish("live_b_" + i, "t", "x" + e, ++versions[e]);
        });
        Instant replayEnd = Instant.now();
        deadline = System.currentTimeMillis() + 120_000;
        while (count(kit, "SELECT (SELECT count(*) FROM outbox WHERE processed_at IS NULL) + (SELECT count(*) FROM delivery WHERE status = 'ready')") > 0 && System.currentTimeMillis() < deadline) sleep(100);
        replayWatch.join(120_000);
        if (replayDoneNanos.get() == 0) throw new IllegalStateException("replay did not finish");
        double replayDrainSeconds = (replayDoneNanos.get() - replayStartNanos) / 1e9;
        stop.set(true);
        dispatcher.stop();
        relayThread.join();

        java.sql.Timestamp bs = java.sql.Timestamp.from(baselineStart), be = java.sql.Timestamp.from(baselineEnd), rs = java.sql.Timestamp.from(replayStart), re = java.sql.Timestamp.from(replayEnd);
        List<Double> base = kit.jdbc.sql("SELECT extract(epoch FROM (a.attempted_at - d.created_at)) * 1000 FROM attempt a JOIN delivery d ON d.id = a.delivery_id WHERE a.status_code = 200 AND d.event_id LIKE 'live_a_%' AND d.created_at BETWEEN ? AND ?")
            .params(bs, be).query(Double.class).list();
        List<Double> during = kit.jdbc.sql("SELECT extract(epoch FROM (a.attempted_at - d.created_at)) * 1000 FROM attempt a JOIN delivery d ON d.id = a.delivery_id WHERE a.status_code = 200 AND d.event_id LIKE 'live_b_%' AND d.created_at BETWEEN ? AND ?")
            .params(rs, re).query(Double.class).list();
        long mismatches = 0;
        try (var c = rxDs.getConnection(); var st = c.createStatement()) {
          var res = st.executeQuery("SELECT entity, version FROM state");
          while (res.next()) {
            int e = Integer.parseInt(res.getString(1).substring(1));
            if (res.getLong(2) != versions[e]) {
              mismatches++;
              if (System.getProperty("bench.debug") != null) {
                System.err.println("MISMATCH x" + e + " state=" + res.getLong(2) + " newest=" + versions[e] + " deliveries="
                    + kit.jdbc.sql("SELECT string_agg(event_id || ' v' || entity_version || ' ' || status || ' ' || lane || ' seq' || seq, '; ' ORDER BY seq) FROM delivery WHERE entity_id = ? AND entity_version >= 20").param("x" + e).query(String.class).single());
              }
            }
          }
        }
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("replay_queued", queued);
        m.put("live_without_replay", summary(base));
        m.put("live_during_replay", summary(during));
        m.put("live_p99_change_ms", round(BenchKit.percentile(during, 99) - BenchKit.percentile(base, 99)));
        m.put("seconds_until_all_replays_delivered", round(replayDrainSeconds));
        Map<String, Object> out = new LinkedHashMap<>();
        outcomes.forEach((k, v) -> out.put(k, v.get()));
        m.put("receiver_outcomes_after_seed", out);
        m.put("stale_overwrites", staleOverwrites.get());
        m.put("entities_whose_final_version_differs_from_newest_published", mismatches);
        return m;
      }
    }
  }
}
