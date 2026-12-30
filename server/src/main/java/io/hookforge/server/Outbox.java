package io.hookforge.server;

import org.springframework.jdbc.core.simple.JdbcClient;

public final class Outbox {
  private Outbox() {}

  /** Call inside the same transaction as the business change. The caller owns commit and rollback. */
  public static void append(JdbcClient jdbc, Event e) {
    jdbc.sql("INSERT INTO outbox (event_id, event_type, entity_id, entity_version, payload) VALUES (?, ?, ?, ?, ?)")
        .params(e.eventId(), e.eventType(), e.entityId(), e.entityVersion(), e.payload())
        .update();
  }
}
