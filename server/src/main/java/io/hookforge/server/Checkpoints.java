package io.hookforge.server;

import io.hookforge.receiver.Signing;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Sends each endpoint a signed message with the highest sequence assigned and the ranges still pending
 * (not yet acknowledged with a 2xx and not dead). The receiver computes missing = assigned - received - pending,
 * so a lost final event is found too.
 */
public final class Checkpoints {
  private final JdbcClient jdbc;
  private final HttpClient http = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).connectTimeout(Duration.ofSeconds(5)).build();

  public Checkpoints(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  /** Builds the checkpoint body for one endpoint, or null if nothing was ever assigned. */
  public String body(String endpointId) {
    Long highest = jdbc.sql("SELECT last_seq FROM sequence_counter WHERE endpoint_id = ? AND lane = 'live'").param(endpointId).query(Long.class).optional().orElse(null);
    if (highest == null || highest == 0) return null;
    List<long[]> pending = jdbc.sql("""
        SELECT min(seq), max(seq) FROM (
          SELECT seq, seq - row_number() OVER (ORDER BY seq) AS grp FROM delivery WHERE endpoint_id = ? AND status = 'ready'
        ) t GROUP BY grp ORDER BY 1
        """).param(endpointId).query((rs, i) -> new long[] {rs.getLong(1), rs.getLong(2)}).list();
    ObjectNode n = Envelope.JSON.createObjectNode();
    n.put("type", "hookforge.checkpoint");
    n.put("lane", "live");
    n.put("highest_assigned", highest);
    ArrayNode ranges = n.putArray("pending");
    for (long[] r : pending) ranges.addArray().add(r[0]).add(r[1]);
    return Envelope.JSON.writeValueAsString(n);
  }

  /** Sends one checkpoint to every endpoint. Returns how many were accepted with a 2xx. */
  public int sendAll() {
    int ok = 0;
    List<String[]> endpoints = jdbc.sql("""
        SELECT id, url, secret, CASE WHEN previous_secret_expires_at > now() THEN previous_secret END FROM endpoint ORDER BY id
        """).query((rs, i) -> new String[] {rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4)}).list();
    for (String[] e : endpoints) {
      String body = body(e[0]);
      if (body == null) continue;
      List<String> secrets = new ArrayList<>(List.of(e[2]));
      if (e[3] != null) secrets.add(e[3]);
      try {
        var headers = Signing.headers(secrets, "chk_" + UUID.randomUUID().toString().replace("-", ""), Instant.now().getEpochSecond(), body);
        HttpRequest.Builder req = HttpRequest.newBuilder(URI.create(e[1])).timeout(Duration.ofSeconds(10))
            .header("content-type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body));
        headers.forEach(req::header);
        int code = http.send(req.build(), HttpResponse.BodyHandlers.discarding()).statusCode();
        if (code >= 200 && code < 300) ok++;
      } catch (Exception ex) {
        if (ex instanceof InterruptedException) Thread.currentThread().interrupt();
        // The next checkpoint covers this one.
      }
    }
    return ok;
  }
}
