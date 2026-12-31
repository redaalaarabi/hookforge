package io.hookforge.server.bench;

import com.sun.net.httpserver.HttpServer;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.hookforge.server.Dispatcher;
import io.hookforge.server.Endpoints;
import io.hookforge.server.Event;
import io.hookforge.server.Outbox;
import io.hookforge.server.Relay;
import io.hookforge.server.Schema;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Diagnosis tool, not a benchmark: the load of the long-snapshot benchmark with a REPEATABLE READ transaction
 * open, sampled for query statistics, waits and index sizes. auto_explain logs every plan of the running,
 * warmed-up instances in the last two seconds of load ("LIVE"), and then, with the load stopped, of a relay run and
 * a claim by a freshly started dispatcher ("PLANS"), which shows the cost of a restart.
 * Arguments: seconds, output directory, "open" or "control".
 */
public final class Diagnose {
  private Diagnose() {}

  public static void main(String[] args) throws Exception {
    int seconds = Integer.parseInt(args[0]);
    Path out = Path.of(args[1]).toAbsolutePath();
    boolean open = args[2].equals("open");
    Files.createDirectories(out);
    var pg = EmbeddedPostgres.builder()
        .setServerConfig("shared_preload_libraries", "pg_stat_statements,auto_explain")
        .setServerConfig("logging_collector", "on")
        .setServerConfig("log_directory", out.toString())
        .setServerConfig("log_filename", "postgres.log")
        .setServerConfig("auto_explain.log_analyze", "on")
        .setServerConfig("auto_explain.log_buffers", "on")
        .setServerConfig("auto_explain.log_nested_statements", "on")
        .setServerConfig("log_lock_waits", "on")
        .setServerConfig("deadlock_timeout", "50ms")
        .start();
    Schema.migrate(pg.getPostgresDatabase());
    HikariConfig c = new HikariConfig();
    c.setJdbcUrl(pg.getJdbcUrl("postgres", "postgres"));
    c.setUsername("postgres");
    c.setMaximumPoolSize(40);
    var ds = new HikariDataSource(c);
    var jdbc = JdbcClient.create(ds);
    var tx = new TransactionTemplate(new DataSourceTransactionManager(ds));
    jdbc.sql("CREATE EXTENSION pg_stat_statements").update();
    jdbc.sql("CREATE EXTENSION pgstattuple").update();

    AtomicInteger received = new AtomicInteger();
    HttpServer rx = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 1024);
    rx.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    rx.createContext("/", ex -> {
      ex.getRequestBody().readAllBytes();
      received.incrementAndGet();
      ex.sendResponseHeaders(200, -1);
      ex.close();
    });
    rx.start();
    var endpoints = new Endpoints(jdbc);
    for (int i = 0; i < 10; i++) endpoints.create("ep" + i, "http://127.0.0.1:" + rx.getAddress().getPort() + "/ep" + i);

    var cfg = new Dispatcher.Config(Duration.ofSeconds(30), Duration.ofSeconds(10), 1000, n -> Duration.ofMillis(200), 50, 1_000_000, Duration.ofSeconds(1), 100_000);
    var dispatcher = new Dispatcher(jdbc, tx, cfg);
    ConcurrentLinkedQueue<Double> claimMs = new ConcurrentLinkedQueue<>();
    ConcurrentLinkedQueue<Double> relayMs = new ConcurrentLinkedQueue<>();
    dispatcher.setClaimTimer(n -> claimMs.add(n / 1e6));
    var relay = new Relay(jdbc, tx);
    AtomicBoolean stop = new AtomicBoolean();
    Thread relayThread = Thread.ofPlatform().start(() -> {
      while (!stop.get()) {
        long t0 = System.nanoTime();
        try {
          if (relay.runOnce(500) > 0) relayMs.add((System.nanoTime() - t0) / 1e6);
          Thread.sleep(20);
        } catch (Exception e) {
          System.err.println("relay: " + e);
        }
      }
    });

    Connection snapshot = null;
    if (open) {
      snapshot = ds.getConnection();
      snapshot.setAutoCommit(false);
      snapshot.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
      try (var st = snapshot.createStatement()) {
        st.execute("SELECT count(*) FROM delivery");
      }
    }
    jdbc.sql("SELECT pg_stat_statements_reset()").query((rs, i) -> 1).list();
    dispatcher.start(Duration.ofMillis(5));

    StringBuilder report = new StringBuilder();
    long start = System.nanoTime();
    int published = 0, lastPublished = 0, lastReceived = 0;
    long nextSample = 30;
    boolean logging = false;
    while ((System.nanoTime() - start) / 1e9 < seconds) {
      if (!logging && (System.nanoTime() - start) / 1e9 >= seconds - 2) {
        logging = true;
        report.append("LIVE PLANS from here\n");
        jdbc.sql("ALTER SYSTEM SET auto_explain.log_min_duration = 0").update();
        jdbc.sql("SELECT pg_reload_conf()").query((rs, i) -> 1).list();
        jdbc.sql("SELECT 'LIVE: begin'").query(String.class).single();
      }
      long due = start + (long) (published * 1e9 / 50);
      long wait = (due - System.nanoTime()) / 1_000_000;
      if (wait > 0) Thread.sleep(wait);
      int k = published++;
      tx.executeWithoutResult(s -> Outbox.append(jdbc, new Event("evt_" + k, "t", "x" + k, 1, "{\"v\":1}")));
      if ((System.nanoTime() - start) / 1e9 >= nextSample) {
        int got = received.get();
        report.append("== t=").append(nextSample).append("s published_in_window=").append(published - lastPublished)
            .append(" delivered_in_window=").append(got - lastReceived)
            .append(" claim_round_ms p50/p99=").append(pct(claimMs)).append(" relay_batch_ms p50/p99=").append(pct(relayMs)).append('\n');
        lastPublished = published;
        lastReceived = got;
        claimMs.clear();
        relayMs.clear();
        sample(jdbc, report);
        jdbc.sql("SELECT pg_stat_statements_reset()").query((rs, i) -> 1).list();
        nextSample += 30;
      }
    }

    jdbc.sql("ALTER SYSTEM SET auto_explain.log_min_duration = -1").update();
    jdbc.sql("SELECT pg_reload_conf()").query((rs, i) -> 1).list();
    jdbc.sql("SELECT 'LIVE: end'").query(String.class).single();
    report.append("TOTAL seconds=").append(seconds).append(" published=").append(published).append(" delivered=").append(received.get()).append('\n');

    // Plans of the application's own statements, with the snapshot still open and the load stopped.
    stop.set(true);
    relayThread.join();
    dispatcher.stop();
    Thread.sleep(2000); // stop() does not wait for a claim that is already running
    for (int i = 0; i < 3; i++) {
      int k = published++;
      tx.executeWithoutResult(s -> Outbox.append(jdbc, new Event("evt_" + k, "t", "x" + k, 1, "{\"v\":1}")));
    }
    report.append("== end of load\n");
    bloat(jdbc, report);
    // Release the leases the stopped dispatcher left, so that the plans below include a claim.
    jdbc.sql("UPDATE delivery SET locked_until = NULL WHERE status = 'ready' AND locked_until IS NOT NULL").update();
    jdbc.sql("ALTER SYSTEM SET auto_explain.log_min_duration = 0").update();
    jdbc.sql("SELECT pg_reload_conf()").query((rs, i) -> 1).list();
    Thread.sleep(1000);
    jdbc.sql("SELECT 'PLANS: relay begins'").query(String.class).single();
    relay.runOnce(500);
    jdbc.sql("SELECT 'PLANS: claim begins'").query(String.class).single();
    new Dispatcher(jdbc, tx, cfg).runOnce();
    jdbc.sql("ALTER SYSTEM SET auto_explain.log_min_duration = -1").update();
    jdbc.sql("SELECT pg_reload_conf()").query((rs, i) -> 1).list();
    Thread.sleep(1000);

    report.append("  lock waits logged (waits longer than 50 ms): ")
        .append(Files.readAllLines(out.resolve("postgres.log")).stream().filter(l -> l.contains("still waiting for")).count()).append('\n');
    Files.writeString(out.resolve("samples.txt"), report.toString());
    if (snapshot != null) {
      snapshot.rollback();
      snapshot.close();
    }
    rx.stop(0);
    ds.close();
    pg.close();
    System.exit(0);
  }

  private static void bloat(JdbcClient jdbc, StringBuilder r) {
    r.append("  heap:");
    for (String t : new String[] {"delivery", "outbox"}) {
      r.append(jdbc.sql("SELECT format(' %s: %s live tuples, %s dead tuples (%s%% of the table), %s MB;', ?::text, tuple_count, dead_tuple_count, dead_tuple_percent, table_len / 1048576) FROM pgstattuple(?::regclass)")
          .params(t, t).query(String.class).single());
    }
    r.append("\n  index (leaf pages, average leaf density):");
    for (String idx : jdbc.sql("SELECT indexrelname FROM pg_stat_user_indexes WHERE relname IN ('delivery','outbox') ORDER BY 1").query(String.class).list()) {
      r.append(jdbc.sql("SELECT format(' %s=%s,%s%%', ?::text, leaf_pages, avg_leaf_density) FROM pgstatindex(?::regclass)").params(idx, idx).query(String.class).single());
    }
    r.append('\n');
  }

  private static String pct(ConcurrentLinkedQueue<Double> q) {
    List<Double> v = new ArrayList<>(q);
    if (v.isEmpty()) return "-";
    Collections.sort(v);
    return String.format("%.1f/%.1f", v.get(v.size() / 2), v.get((int) Math.ceil(v.size() * 0.99) - 1));
  }

  private static void sample(JdbcClient jdbc, StringBuilder r) {
    jdbc.sql("""
        SELECT calls, round(total_exec_time) AS ms, (shared_blks_hit + shared_blks_read) / greatest(calls, 1) AS blocks_per_call,
               rows, left(regexp_replace(query, '\\s+', ' ', 'g'), 110) AS q
        FROM pg_stat_statements ORDER BY total_exec_time DESC LIMIT 7
        """).query((rs, i) -> String.format("  %8d calls %8d ms %8d blocks/call  %s", rs.getLong("calls"), rs.getLong("ms"), rs.getLong("blocks_per_call"), rs.getString("q")))
        .list().forEach(l -> r.append(l).append('\n'));
    r.append("  waits: ").append(jdbc.sql("""
        SELECT coalesce(string_agg(w || '=' || n, ' '), 'none') FROM (
          SELECT coalesce(wait_event_type || ':' || wait_event, 'on-cpu') AS w, count(*) AS n FROM pg_stat_activity
          WHERE datname = 'postgres' AND state = 'active' AND pid <> pg_backend_pid() GROUP BY 1) x
        """).query(String.class).single()).append('\n');
    r.append("  indexes (leaf_pages):");
    for (String idx : jdbc.sql("SELECT indexrelname FROM pg_stat_user_indexes WHERE relname IN ('delivery','sequence_counter','sequence_log','outbox') ORDER BY 1").query(String.class).list()) {
      r.append(' ').append(idx).append('=').append(jdbc.sql("SELECT leaf_pages FROM pgstatindex(?::regclass)").param(idx).query(Long.class).single());
    }
    r.append("\n  dead tuples: ").append(jdbc.sql("SELECT string_agg(relname || '=' || n_dead_tup, ' ') FROM pg_stat_user_tables WHERE relname IN ('delivery','sequence_counter','sequence_log','outbox','endpoint')").query(String.class).single()).append('\n');
  }
}
