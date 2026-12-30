package io.hookforge.server.bench;

import io.hookforge.server.Dispatcher;
import java.time.Duration;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** A dispatcher in its own OS process, so the benchmark can kill it with SIGKILL. */
public final class DispatcherProcess {
  private DispatcherProcess() {}

  public static void main(String[] args) throws Exception {
    HikariConfig c = new HikariConfig();
    c.setJdbcUrl(args[0]);
    c.setUsername("postgres");
    c.setMaximumPoolSize(12);
    var ds = new HikariDataSource(c);
    var cfg = new Dispatcher.Config(Duration.ofSeconds(3), Duration.ofSeconds(2), 1000, n -> Duration.ofMillis(200), 50, 1_000_000, Duration.ofSeconds(1), 100_000);
    new Dispatcher(JdbcClient.create(ds), new TransactionTemplate(new DataSourceTransactionManager(ds)), cfg).start(Duration.ofMillis(20));
    Thread.currentThread().join();
  }
}
