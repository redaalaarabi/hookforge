package io.hookforge.server;

import java.security.SecureRandom;
import java.util.Base64;
import org.springframework.jdbc.core.simple.JdbcClient;

public final class Endpoints {
  private final JdbcClient jdbc;

  public Endpoints(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  /** Creates an endpoint and returns its signing secret. An empty eventTypes list subscribes to all types. */
  public String create(String id, String url, String... eventTypes) {
    String secret = newSecret();
    jdbc.sql("INSERT INTO endpoint (id, url, secret, event_types) VALUES (?, ?, ?, ?)")
        .params(id, url, secret, eventTypes)
        .update();
    return secret;
  }

  /** Starts rotation: the old secret keeps signing until it expires, so receivers can switch without downtime. */
  public String rotateSecret(String id, java.time.Duration overlap) {
    String secret = newSecret();
    jdbc.sql("UPDATE endpoint SET previous_secret = secret, previous_secret_expires_at = now() + make_interval(secs => ?), secret = ? WHERE id = ?")
        .params(overlap.toSeconds(), secret, id)
        .update();
    return secret;
  }

  static String newSecret() {
    byte[] b = new byte[32];
    new SecureRandom().nextBytes(b);
    return "whsec_" + Base64.getEncoder().encodeToString(b);
  }
}
