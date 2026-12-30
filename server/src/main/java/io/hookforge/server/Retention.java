package io.hookforge.server;

import java.time.Duration;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Removes finished work so the delivery and outbox tables stay small. Dead letters are kept. */
public final class Retention {
  private Retention() {}

  /** Deletes done deliveries and processed outbox rows older than keep. Redelivery of those is no longer possible. Returns rows deleted. */
  public static int purge(JdbcClient jdbc, Duration keep) {
    double secs = keep.toMillis() / 1000.0;
    int a = jdbc.sql("DELETE FROM delivery WHERE status = 'done' AND created_at < now() - make_interval(secs => ?)").param(secs).update();
    int b = jdbc.sql("DELETE FROM outbox WHERE processed_at IS NOT NULL AND processed_at < now() - make_interval(secs => ?)").param(secs).update();
    return a + b;
  }
}
