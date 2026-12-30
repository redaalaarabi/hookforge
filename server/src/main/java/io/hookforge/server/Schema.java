package io.hookforge.server;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import javax.sql.DataSource;

/** Applies db/V*.sql files in order. Each file runs once and is recorded in schema_version. */
public final class Schema {
  static final List<String> FILES = List.of("V1__outbox.sql", "V2__sequences.sql", "V3__isolation.sql", "V4__orders.sql", "V5__flat_claims.sql");

  private Schema() {}

  public static void migrate(DataSource ds) {
    try (Connection c = ds.getConnection(); Statement st = c.createStatement()) {
      st.execute("CREATE TABLE IF NOT EXISTS schema_version (file text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())");
      st.execute("SELECT pg_advisory_lock(727274)");
      try {
        for (String file : FILES) {
          var done = st.executeQuery("SELECT 1 FROM schema_version WHERE file = '" + file + "'");
          boolean applied = done.next();
          if (applied) continue;
          c.setAutoCommit(false);
          st.execute(read(file));
          st.execute("INSERT INTO schema_version (file) VALUES ('" + file + "')");
          c.commit();
          c.setAutoCommit(true);
        }
      } finally {
        st.execute("SELECT pg_advisory_unlock(727274)");
      }
    } catch (SQLException e) {
      throw new IllegalStateException("migration failed", e);
    }
  }

  private static String read(String file) {
    try (InputStream in = Schema.class.getResourceAsStream("/db/" + file)) {
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }
}
