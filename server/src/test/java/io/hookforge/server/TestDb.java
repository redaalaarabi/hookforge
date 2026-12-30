package io.hookforge.server;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.io.IOException;
import java.sql.Connection;
import java.sql.Statement;
import javax.sql.DataSource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** One embedded PostgreSQL per test JVM; reset() gives each test an empty, migrated schema. */
public final class TestDb {
  private static EmbeddedPostgres pg;
  public final DataSource ds;
  public final JdbcClient jdbc;
  public final TransactionTemplate tx;

  private TestDb(DataSource ds) {
    this.ds = ds;
    this.jdbc = JdbcClient.create(ds);
    this.tx = new TransactionTemplate(new DataSourceTransactionManager(ds));
  }

  public static synchronized TestDb reset() {
    try {
      if (pg == null) pg = EmbeddedPostgres.builder().start();
      DataSource ds = pg.getPostgresDatabase();
      try (Connection c = ds.getConnection(); Statement st = c.createStatement()) {
        st.execute("DROP SCHEMA public CASCADE");
        st.execute("CREATE SCHEMA public");
      }
      Schema.migrate(ds);
      return new TestDb(ds);
    } catch (IOException | java.sql.SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  /** A fresh empty database on the same server, for the receiver side of a test. */
  public static synchronized DataSource freshDatabase(String name) {
    try {
      DataSource admin = pg.getPostgresDatabase();
      try (Connection c = admin.getConnection(); Statement st = c.createStatement()) {
        st.execute("DROP DATABASE IF EXISTS " + name + " WITH (FORCE)");
        st.execute("CREATE DATABASE " + name);
      }
      return pg.getDatabase("postgres", name);
    } catch (java.sql.SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  public static synchronized String jdbcUrl() {
    return pg.getJdbcUrl("postgres", "postgres");
  }

  public static String version(TestDb db) {
    return db.jdbc.sql("SHOW server_version").query(String.class).single();
  }
}
