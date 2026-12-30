package io.hookforge.server;

import java.io.IOException;
import java.time.Duration;
import java.time.YearMonth;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Runs the relay, dispatcher, checkpoint sender and HTTP API against the configured PostgreSQL database.
 * Settings: spring.datasource.*, hookforge.api-port, hookforge.admin-token, hookforge.checkpoint-interval.
 */
@SpringBootApplication
public class HookforgeApplication {
  public static void main(String[] args) {
    SpringApplication.run(HookforgeApplication.class, args);
  }

  @Bean
  Relay relay(JdbcClient jdbc, TransactionTemplate tx) {
    return new Relay(jdbc, tx);
  }

  @Bean
  Dispatcher dispatcher(JdbcClient jdbc, TransactionTemplate tx) {
    return new Dispatcher(jdbc, tx, Dispatcher.Config.defaults());
  }

  @Bean
  Checkpoints checkpoints(JdbcClient jdbc) {
    return new Checkpoints(jdbc);
  }

  @Bean(destroyMethod = "close")
  ApiServer apiServer(JdbcClient jdbc, @Value("${hookforge.api-port:8080}") int port, @Value("${hookforge.admin-token:}") String token) throws IOException {
    return new ApiServer(jdbc, new Replay(jdbc), port, token);
  }

  @Bean(destroyMethod = "stop")
  Worker worker(DataSource ds, JdbcClient jdbc, Relay relay, Dispatcher dispatcher, Checkpoints checkpoints,
                @Value("${hookforge.checkpoint-interval:PT30S}") Duration checkpointInterval) {
    return new Worker(ds, jdbc, relay, dispatcher, checkpoints, checkpointInterval);
  }

  @Bean
  ApplicationRunner startWorker(Worker worker) {
    return new ApplicationRunner() {
      @Override
      public void run(ApplicationArguments args) {
        worker.start();
      }
    };
  }

  /** Background loops. Migrates the schema first. */
  static final class Worker {
    private final DataSource ds;
    private final JdbcClient jdbc;
    private final Relay relay;
    private final Dispatcher dispatcher;
    private final Checkpoints checkpoints;
    private final Duration checkpointInterval;
    private final ScheduledExecutorService timer = Executors.newScheduledThreadPool(2);

    Worker(DataSource ds, JdbcClient jdbc, Relay relay, Dispatcher dispatcher, Checkpoints checkpoints, Duration checkpointInterval) {
      this.ds = ds;
      this.jdbc = jdbc;
      this.relay = relay;
      this.dispatcher = dispatcher;
      this.checkpoints = checkpoints;
      this.checkpointInterval = checkpointInterval;
    }

    void start() {
      Schema.migrate(ds);
      Partitions.ensureCurrentAndNext(jdbc, YearMonth.now());
      timer.scheduleWithFixedDelay(guarded(() -> { while (relay.runOnce(200) > 0) { /* drain */ } }), 0, 200, TimeUnit.MILLISECONDS);
      timer.scheduleWithFixedDelay(guarded(checkpoints::sendAll), checkpointInterval.toMillis(), checkpointInterval.toMillis(), TimeUnit.MILLISECONDS);
      timer.scheduleWithFixedDelay(guarded(() -> Partitions.ensureCurrentAndNext(jdbc, YearMonth.now())), 1, 1, TimeUnit.HOURS);
      dispatcher.start(Duration.ofMillis(100));
    }

    void stop() {
      dispatcher.stop();
      timer.shutdownNow();
    }

    private static Runnable guarded(Runnable r) {
      return () -> {
        try {
          r.run();
        } catch (RuntimeException e) {
          System.err.println("hookforge worker error: " + e); // the next tick retries
        }
      };
    }
  }
}
