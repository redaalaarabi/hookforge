package io.hookforge.server.orders;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.LongSupplier;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Compares the provider's list API with local orders and applies the difference.
 * Each run scans payments updated in [watermark - overlap, now). The overlap re-reads recent history because a
 * list API can show a payment later than the time it was updated. The watermark only moves after a full scan.
 */
public final class Reconciler {
  /** Result of one run. */
  public record Report(int scanned, int missing, int stale, int pages) {}

  private static final JsonMapper JSON = JsonMapper.builder().build();
  private final JdbcClient jdbc;
  private final OrderService orders;
  private final String apiBase;
  private final Duration overlap;
  private final int pageSize;
  private final int attempts;
  private final LongSupplier clockMs;
  private final HttpClient http = HttpClient.newHttpClient();

  public Reconciler(JdbcClient jdbc, OrderService orders, String apiBase, Duration overlap, int pageSize, int attempts, LongSupplier clockMs) {
    this.jdbc = jdbc;
    this.orders = orders;
    this.apiBase = apiBase;
    this.overlap = overlap;
    this.pageSize = pageSize;
    this.attempts = attempts;
    this.clockMs = clockMs;
  }

  public Report runOnce() throws IOException, InterruptedException {
    long now = clockMs.getAsLong();
    long mark = jdbc.sql("SELECT watermark_ms FROM reconcile_state WHERE name = 'orders'").query(Long.class).optional().orElse(0L);
    long from = Math.max(0, mark - overlap.toMillis());
    int scanned = 0, missing = 0, stale = 0, pages = 0;
    String cursor = null;
    do {
      JsonNode page = fetch(from, now, cursor);
      pages++;
      for (JsonNode d : page.path("data")) {
        scanned++;
        Payment p = new Payment(d.path("id").asString(), d.path("amount_cents").asLong(), d.path("status").asString(), d.path("version").asLong(), d.path("updated_ms").asLong());
        Long local = jdbc.sql("SELECT version FROM orders WHERE id = ?").param(p.id()).query(Long.class).optional().orElse(null);
        if (local == null) {
          if (orders.apply(p, "reconcile")) missing++;
        } else if (local < p.version()) {
          if (orders.apply(p, "reconcile")) stale++;
        }
      }
      JsonNode next = page.path("next_cursor");
      cursor = next.isNull() || next.isMissingNode() ? null : next.asString();
    } while (cursor != null);
    jdbc.sql("INSERT INTO reconcile_state (name, watermark_ms) VALUES ('orders', ?) ON CONFLICT (name) DO UPDATE SET watermark_ms = EXCLUDED.watermark_ms").param(now).update();
    return new Report(scanned, missing, stale, pages);
  }

  private JsonNode fetch(long from, long to, String cursor) throws IOException, InterruptedException {
    String url = apiBase + "/v1/payments?updated_gte=" + from + "&updated_lt=" + to + "&limit=" + pageSize
        + (cursor == null ? "" : "&cursor=" + URLEncoder.encode(cursor, StandardCharsets.UTF_8));
    IOException last = null;
    for (int i = 1; i <= attempts; i++) {
      HttpResponse<String> res = http.send(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(10)).GET().build(), HttpResponse.BodyHandlers.ofString());
      if (res.statusCode() == 200) return JSON.readTree(res.body());
      last = new IOException("provider list API returned HTTP " + res.statusCode());
      Thread.sleep(10L * i);
    }
    throw last;
  }
}
