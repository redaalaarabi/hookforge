package io.hookforge.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.hookforge.receiver.Signing;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * HTTP API for receivers. POST /api/endpoints/{id}/redeliver, signed with that endpoint's secret
 * (same Standard Webhooks headers as deliveries). Body: {"ranges":[[from,to],...],"dry_run":true|false}.
 */
public final class ApiServer implements AutoCloseable {
  private final JdbcClient jdbc;
  private static final long MAX_REPLAY_RANGE = io.hookforge.receiver.Range.MAX_SEQUENCES_PER_REQUEST;
  private static final int MAX_RANGES = io.hookforge.receiver.Range.MAX_RANGES_PER_REQUEST;
  private final Replay replay;
  private final Dashboard dashboard;
  private final String adminToken;
  private final HttpServer server;

  /** adminToken protects /api/admin/*; if null or blank those routes answer 404. */
  public ApiServer(JdbcClient jdbc, Replay replay, int port, String adminToken) throws IOException {
    this(jdbc, replay, new InetSocketAddress(port), adminToken);
  }

  /** Same, listening on one address only, for example 127.0.0.1. */
  public ApiServer(JdbcClient jdbc, Replay replay, InetSocketAddress address, String adminToken) throws IOException {
    this.jdbc = jdbc;
    this.replay = replay;
    this.dashboard = new Dashboard(jdbc);
    this.adminToken = adminToken == null || adminToken.isBlank() ? null : adminToken;
    this.server = HttpServer.create(address, 0);
    server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    server.createContext("/api/endpoints/", this::route);
    server.createContext("/api/admin/", this::admin);
    server.start();
  }

  InetSocketAddress address() {
    return server.getAddress();
  }

  public int port() {
    return server.getAddress().getPort();
  }

  private void route(HttpExchange ex) throws IOException {
    try {
      String[] parts = ex.getRequestURI().getPath().split("/");
      // ["", "api", "endpoints", id, "redeliver"]
      if (parts.length != 5 || !parts[4].equals("redeliver") || !ex.getRequestMethod().equals("POST")) {
        reply(ex, 404, "{\"error\":\"not found\"}");
        return;
      }
      String body = readBody(ex);
      Map<String, String> headers = new HashMap<>();
      ex.getRequestHeaders().forEach((k, v) -> headers.put(k.toLowerCase(), v.get(0)));
      if (!Signing.verify(secrets(parts[3]), headers, body, Duration.ofMinutes(5), Instant.now())) {
        reply(ex, 401, "{\"error\":\"bad signature\"}");
        return;
      }
      JsonNode req = Envelope.parse(body);
      boolean dryRun = req.path("dry_run").asBoolean(false);
      List<Long> seqs = new ArrayList<>();
      if (req.path("ranges").size() > MAX_RANGES) {
        reply(ex, 400, "{\"error\":\"too many ranges\"}");
        return;
      }
      long total = 0;
      for (JsonNode r : req.path("ranges")) {
        long from = r.get(0).asLong(), to = r.get(1).asLong();
        if (from < 1 || to < from || to - from >= MAX_REPLAY_RANGE || (total += to - from + 1) > MAX_REPLAY_RANGE) {
          reply(ex, 400, "{\"error\":\"ranges must be valid and cover at most " + MAX_REPLAY_RANGE + " sequences\"}");
          return;
        }
        seqs.addAll(dryRun ? replay.preview(parts[3], from, to) : replay.redeliver(parts[3], from, to));
      }
      ObjectNode out = Envelope.JSON.createObjectNode();
      out.put("dry_run", dryRun);
      var arr = out.putArray("seqs");
      seqs.forEach(arr::add);
      reply(ex, 200, Envelope.JSON.writeValueAsString(out));
    } catch (TooLarge e) {
      reply(ex, 413, "{\"error\":\"body too large\"}");
    } catch (RuntimeException e) {
      reply(ex, 400, "{\"error\":\"bad request\"}");
    }
  }

  private void admin(HttpExchange ex) throws IOException {
    try {
      if (adminToken == null) {
        reply(ex, 404, "{\"error\":\"not found\"}");
        return;
      }
      String auth = ex.getRequestHeaders().getFirst("authorization");
      byte[] given = (auth == null ? "" : auth).getBytes(StandardCharsets.UTF_8);
      if (!java.security.MessageDigest.isEqual(given, ("Bearer " + adminToken).getBytes(StandardCharsets.UTF_8))) {
        reply(ex, 401, "{\"error\":\"unauthorized\"}");
        return;
      }
      String[] parts = ex.getRequestURI().getPath().split("/");
      String method = ex.getRequestMethod();
      // ["", "api", "admin", "endpoints"] or [... , id, "timeline" | "dead-letters" | "replay"]
      if (parts.length == 4 && parts[3].equals("endpoints") && method.equals("GET")) {
        reply(ex, 200, Envelope.JSON.writeValueAsString(dashboard.endpoints()));
      } else if (parts.length == 6 && parts[3].equals("endpoints") && parts[5].equals("timeline") && method.equals("GET")) {
        reply(ex, 200, Envelope.JSON.writeValueAsString(dashboard.timeline(parts[4])));
      } else if (parts.length == 6 && parts[3].equals("endpoints") && parts[5].equals("dead-letters") && method.equals("GET")) {
        reply(ex, 200, Envelope.JSON.writeValueAsString(dashboard.deadLetters(parts[4])));
      } else if (parts.length == 6 && parts[3].equals("endpoints") && parts[5].equals("replay") && method.equals("POST")) {
        JsonNode req = Envelope.parse(readBody(ex));
        long from = req.path("from").asLong(), to = req.path("to").asLong();
        if (from < 1 || to < from || to - from >= MAX_REPLAY_RANGE) {
          reply(ex, 400, "{\"error\":\"range must satisfy 1 <= from <= to and span at most " + MAX_REPLAY_RANGE + " sequences\"}");
          return;
        }
        boolean dryRun = req.path("dry_run").asBoolean(true);
        List<Long> seqs = dryRun ? replay.preview(parts[4], from, to) : replay.redeliver(parts[4], from, to);
        ObjectNode out = Envelope.JSON.createObjectNode();
        out.put("dry_run", dryRun);
        out.put("count", seqs.size());
        var arr = out.putArray("seqs");
        seqs.stream().limit(100).forEach(arr::add);
        reply(ex, 200, Envelope.JSON.writeValueAsString(out));
      } else {
        reply(ex, 404, "{\"error\":\"not found\"}");
      }
    } catch (TooLarge e) {
      reply(ex, 413, "{\"error\":\"body too large\"}");
    } catch (RuntimeException e) {
      reply(ex, 400, "{\"error\":\"bad request\"}");
    }
  }

  private List<String> secrets(String endpointId) {
    List<String[]> rows = jdbc.sql("SELECT secret, CASE WHEN previous_secret_expires_at > now() THEN previous_secret END FROM endpoint WHERE id = ?")
        .param(endpointId).query((rs, i) -> new String[] {rs.getString(1), rs.getString(2)}).list();
    if (rows.isEmpty()) return List.of();
    return rows.get(0)[1] == null ? List.of(rows.get(0)[0]) : List.of(rows.get(0)[0], rows.get(0)[1]);
  }

  private static final int MAX_BODY = 1_000_000;

  private static final class TooLarge extends RuntimeException {}

  /** Reads at most MAX_BODY bytes; a larger body raises TooLarge. */
  private static String readBody(HttpExchange ex) throws IOException {
    byte[] b = ex.getRequestBody().readNBytes(MAX_BODY + 1);
    if (b.length > MAX_BODY) throw new TooLarge();
    return new String(b, StandardCharsets.UTF_8);
  }

  private static void reply(HttpExchange ex, int code, String json) throws IOException {
    byte[] b = json.getBytes(StandardCharsets.UTF_8);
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
