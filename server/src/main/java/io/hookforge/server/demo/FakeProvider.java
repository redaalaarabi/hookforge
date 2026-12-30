package io.hookforge.server.demo;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.hookforge.server.orders.Payment;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * A stand-in for a payment provider. It pushes each change to a webhook sink but drops a configurable share of
 * them, and serves a list API (GET /v1/payments) that is always complete once a record becomes visible.
 * visibleDelayMs models a list API that lags behind writes.
 */
public final class FakeProvider implements AutoCloseable {
  private record Stored(Payment payment, long visibleAtMs) {}

  private final LongSupplier clockMs;
  private final Consumer<Payment> webhookSink;
  private final double dropRate;
  private final long visibleDelayMs;
  private final Random random;
  private final Map<String, Stored> payments = new HashMap<>();
  private final HttpServer server;
  /** Number of upcoming list requests that answer HTTP 500. */
  public final AtomicInteger failNextListRequests = new AtomicInteger();
  public int webhooksSent;
  public int webhooksDropped;

  public FakeProvider(LongSupplier clockMs, Consumer<Payment> webhookSink, double dropRate, long visibleDelayMs, long seed) throws IOException {
    this.clockMs = clockMs;
    this.webhookSink = webhookSink;
    this.dropRate = dropRate;
    this.visibleDelayMs = visibleDelayMs;
    this.random = new Random(seed);
    this.server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/v1/payments", this::list);
    server.start();
  }

  public String url() {
    return "http://127.0.0.1:" + server.getAddress().getPort();
  }

  /** Creates or updates a payment, then pushes it to the sink unless the event is dropped. */
  public synchronized Payment upsert(String id, long amountCents, String status) {
    Stored old = payments.get(id);
    long now = clockMs.getAsLong();
    Payment p = new Payment(id, amountCents, status, old == null ? 1 : old.payment().version() + 1, now);
    payments.put(id, new Stored(p, now + visibleDelayMs));
    if (random.nextDouble() < dropRate) {
      webhooksDropped++;
    } else {
      webhooksSent++;
      webhookSink.accept(p);
    }
    return p;
  }

  public synchronized List<Payment> all() {
    return payments.values().stream().map(Stored::payment).sorted(Comparator.comparing(Payment::id)).toList();
  }

  private synchronized void list(HttpExchange ex) throws IOException {
    if (failNextListRequests.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
      send(ex, 500, "{\"error\":\"unavailable\"}");
      return;
    }
    Map<String, String> q = new HashMap<>();
    for (String kv : ex.getRequestURI().getRawQuery().split("&")) {
      String[] p = kv.split("=", 2);
      q.put(p[0], URLDecoder.decode(p.length > 1 ? p[1] : "", StandardCharsets.UTF_8));
    }
    long gte = Long.parseLong(q.get("updated_gte")), lt = Long.parseLong(q.get("updated_lt"));
    int limit = Integer.parseInt(q.get("limit"));
    String cursor = q.get("cursor"); // "<updated_ms>:<id>", the last row of the previous page
    long now = clockMs.getAsLong();
    List<Payment> rows = new ArrayList<>();
    for (Stored s : payments.values()) {
      Payment p = s.payment();
      if (s.visibleAtMs() > now || p.updatedMs() < gte || p.updatedMs() >= lt) continue;
      if (cursor != null) {
        int i = cursor.indexOf(':');
        long cu = Long.parseLong(cursor.substring(0, i));
        String cid = cursor.substring(i + 1);
        if (p.updatedMs() < cu || (p.updatedMs() == cu && p.id().compareTo(cid) <= 0)) continue;
      }
      rows.add(p);
    }
    rows.sort(Comparator.comparingLong(Payment::updatedMs).thenComparing(Payment::id));
    boolean more = rows.size() > limit;
    List<Payment> page = more ? rows.subList(0, limit) : rows;
    StringBuilder sb = new StringBuilder("{\"data\":[");
    for (int i = 0; i < page.size(); i++) {
      Payment p = page.get(i);
      if (i > 0) sb.append(',');
      sb.append("{\"id\":\"").append(p.id()).append("\",\"amount_cents\":").append(p.amountCents()).append(",\"status\":\"").append(p.status())
          .append("\",\"version\":").append(p.version()).append(",\"updated_ms\":").append(p.updatedMs()).append('}');
    }
    sb.append("],\"next_cursor\":");
    if (more) {
      Payment last = page.get(page.size() - 1);
      sb.append('"').append(last.updatedMs()).append(':').append(last.id()).append('"');
    } else {
      sb.append("null");
    }
    send(ex, 200, sb.append('}').toString());
  }

  private static void send(HttpExchange ex, int code, String body) throws IOException {
    byte[] b = body.getBytes(StandardCharsets.UTF_8);
    ex.getResponseHeaders().add("content-type", "application/json");
    ex.sendResponseHeaders(code, b.length);
    ex.getResponseBody().write(b);
    ex.close();
  }

  @Override
  public void close() {
    server.stop(0);
  }
}
