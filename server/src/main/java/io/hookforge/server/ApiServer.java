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
  private final Replay replay;
  private final HttpServer server;

  public ApiServer(JdbcClient jdbc, Replay replay, int port) throws IOException {
    this.jdbc = jdbc;
    this.replay = replay;
    this.server = HttpServer.create(new InetSocketAddress(port), 0);
    server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    server.createContext("/api/endpoints/", this::route);
    server.start();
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
      String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
      Map<String, String> headers = new HashMap<>();
      ex.getRequestHeaders().forEach((k, v) -> headers.put(k.toLowerCase(), v.get(0)));
      if (!Signing.verify(secrets(parts[3]), headers, body, Duration.ofMinutes(5), Instant.now())) {
        reply(ex, 401, "{\"error\":\"bad signature\"}");
        return;
      }
      JsonNode req = Envelope.parse(body);
      boolean dryRun = req.path("dry_run").asBoolean(false);
      List<Long> seqs = new ArrayList<>();
      for (JsonNode r : req.path("ranges")) {
        long from = r.get(0).asLong(), to = r.get(1).asLong();
        seqs.addAll(dryRun ? replay.preview(parts[3], from, to) : replay.redeliver(parts[3], from, to));
      }
      ObjectNode out = Envelope.JSON.createObjectNode();
      out.put("dry_run", dryRun);
      var arr = out.putArray("seqs");
      seqs.forEach(arr::add);
      reply(ex, 200, Envelope.JSON.writeValueAsString(out));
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
