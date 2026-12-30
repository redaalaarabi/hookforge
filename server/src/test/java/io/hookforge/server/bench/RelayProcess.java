package io.hookforge.server.bench;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.hookforge.server.Relay;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** A relay in its own OS process, so the benchmark can kill it with SIGKILL. Prints "ready" before it starts. */
public final class RelayProcess {
  private RelayProcess() {}

  public static void main(String[] args) throws Exception {
    HikariConfig c = new HikariConfig();
    c.setJdbcUrl(args[0]);
    c.setUsername("postgres");
    c.setMaximumPoolSize(4);
    var ds = new HikariDataSource(c);
    var relay = new Relay(JdbcClient.create(ds), new TransactionTemplate(new DataSourceTransactionManager(ds)));
    int batch = Integer.parseInt(args[1]);
    System.out.println("ready");
    while (true) {
      if (relay.runOnce(batch) == 0) Thread.sleep(10);
    }
  }
}
