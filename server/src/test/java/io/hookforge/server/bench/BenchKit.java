package io.hookforge.server.bench;

import com.sun.net.httpserver.HttpServer;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.hookforge.server.Event;
import io.hookforge.server.Outbox;
import io.hookforge.server.TestDb;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.LinkedHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

/** Shared helpers for the benchmark scenarios. Test scope: it uses the embedded PostgreSQL. */
final class BenchKit implements AutoCloseable {
  static final JsonMapper JSON = JsonMapper.builder().build();

  final HikariDataSource ds;
  final JdbcClient jdbc;
  final TransactionTemplate tx;

  BenchKit(int poolSize) {
    TestDb.reset(); // starts PostgreSQL if needed and creates an empty migrated schema
    HikariConfig c = new HikariConfig();
    c.setJdbcUrl(TestDb.jdbcUrl());
    c.setUsername("postgres");
    c.setMaximumPoolSize(poolSize);
    this.ds = new HikariDataSource(c);
    this.jdbc = JdbcClient.create(ds);
    this.tx = new TransactionTemplate(new DataSourceTransactionManager(ds));
  }

  void publish(String eventId, String type, String entity, long version) {
    tx.executeWithoutResult(s -> Outbox.append(jdbc, new Event(eventId, type, entity, version, "{\"v\":" + version + "}")));
  }

  @Override
  public void close() {
    ds.close();
  }

  /** A pooled connection source for a new database on the embedded server. */
  static HikariDataSource freshPool(String name, int size) {
    TestDb.freshDatabase(name);
    HikariConfig c = new HikariConfig();
    c.setJdbcUrl(TestDb.jdbcUrl().replaceFirst("/postgres$", "/" + name));
    c.setUsername("postgres");
    c.setMaximumPoolSize(size);
    return new HikariDataSource(c);
  }

  static double percentile(List<Double> values, double p) {
    if (values.isEmpty()) return Double.NaN;
    List<Double> s = new ArrayList<>(values);
    Collections.sort(s);
    int i = (int) Math.ceil(p / 100.0 * s.size()) - 1;
    return s.get(Math.max(0, Math.min(s.size() - 1, i)));
  }

  static Map<String, Object> hardware(BenchKit kit) {
    Map<String, Object> h = new LinkedHashMap<>();
    h.put("cpus_visible_to_jvm", Runtime.getRuntime().availableProcessors());
    h.put("cpu_model", firstMatch("/proc/cpuinfo", "model name"));
    h.put("memory_total", firstMatch("/proc/meminfo", "MemTotal"));
    h.put("os", System.getProperty("os.name") + " " + System.getProperty("os.version"));
    h.put("java", System.getProperty("java.vendor") + " " + System.getProperty("java.version"));
    h.put("postgresql", kit.jdbc.sql("SHOW server_version").query(String.class).single() + " (embedded binaries from io.zonky.test.postgres, default configuration)");
    h.put("container_limits", "none: Docker is not available in the benchmark environment, so no fixed CPU or memory limits were applied");
    return h;
  }

  private static String firstMatch(String file, String key) {
    try {
      for (String line : Files.readAllLines(Path.of(file))) if (line.startsWith(key)) return line.substring(line.indexOf(':') + 1).trim();
    } catch (IOException e) {
      return "unknown";
    }
    return "unknown";
  }

  record Req(String path, Map<String, String> headers, String body) {}

  /** HTTP server for load tests. Does not verify signatures itself. handler returns the status and may block. */
  static final class LoadServer implements AutoCloseable {
    final ConcurrentHashMap<String, AtomicInteger> byWebhookId = new ConcurrentHashMap<>();
    final AtomicInteger requests = new AtomicInteger();
    volatile Function<Req, Integer> handler = r -> 200;
    private final HttpServer server;

    LoadServer() throws IOException {
      server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 1024);
      server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
      server.createContext("/", ex -> {
        String body = new String(ex.getRequestBody().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        Map<String, String> headers = new java.util.HashMap<>();
        ex.getRequestHeaders().forEach((k, v) -> headers.put(k.toLowerCase(), v.get(0)));
        String id = headers.get("webhook-id");
        requests.incrementAndGet();
        if (!id.startsWith("chk_")) byWebhookId.computeIfAbsent(id, k -> new AtomicInteger()).incrementAndGet();
        int code;
        try {
          code = handler.apply(new Req(ex.getRequestURI().getPath(), headers, body));
        } catch (RuntimeException e) {
          code = 500;
        }
        ex.sendResponseHeaders(code, -1);
        ex.close();
      });
      server.start();
    }

    String url(String path) {
      return "http://127.0.0.1:" + server.getAddress().getPort() + path;
    }

    @Override
    public void close() {
      server.stop(0);
    }
  }
}
