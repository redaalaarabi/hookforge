package io.hookforge.server.bench;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.hookforge.server.Event;
import io.hookforge.server.Outbox;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Plays the application: commits business rows with their outbox events, one transaction each, prints
 * "committed" and then waits to be killed. It never runs a relay.
 */
public final class PublisherProcess {
  private PublisherProcess() {}

  public static void main(String[] args) throws Exception {
    HikariConfig c = new HikariConfig();
    c.setJdbcUrl(args[0]);
    c.setUsername("postgres");
    c.setMaximumPoolSize(2);
    var ds = new HikariDataSource(c);
    var jdbc = JdbcClient.create(ds);
    var tx = new TransactionTemplate(new DataSourceTransactionManager(ds));
    int round = Integer.parseInt(args[1]);
    int events = Integer.parseInt(args[2]);
    for (int i = 0; i < events; i++) {
      String id = "evt_" + round + "_" + i;
      tx.executeWithoutResult(s -> {
        jdbc.sql("INSERT INTO bench_business (id) VALUES (?)").param(id).update();
        Outbox.append(jdbc, new Event(id, "t", id, 1, "{}"));
      });
    }
    System.out.println("committed");
    Thread.currentThread().join();
  }
}
