package io.hookforge.server;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;

/** Starts the real application wiring and sends one event end to end. */
class ApplicationTest {
  @Test
  void eventAppendedToTheOutboxIsDeliveredSignedAndCheckpointed() {
    var db = TestDb.reset();
    String secret = new Endpoints(db.jdbc).create("e", "http://x/");
    try (var rx = new TestReceiver(List.of(secret))) {
      db.jdbc.sql("UPDATE endpoint SET url = ?").param(rx.url()).update();
      db.tx.executeWithoutResult(s -> Outbox.append(db.jdbc, new Event("evt_1", "order.created", "o1", 1, "{\"total\":5}")));
      try (ConfigurableApplicationContext ctx = SpringApplication.run(HookforgeApplication.class,
          "--spring.datasource.url=" + TestDb.jdbcUrl(), "--spring.datasource.username=postgres", "--hookforge.api-port=0",
          "--hookforge.admin-token=t", "--hookforge.checkpoint-interval=PT1S")) {
        IsolationTest.waitFor(() -> rx.requests.size() >= 2, 10_000);
        assertThat(rx.requests.get(0).signatureValid()).isTrue();
        assertThat(rx.requests.get(0).body()).contains("\"event_id\":\"evt_1\"").contains("\"seq\":1").contains("\"data\":{\"total\":5}");
        var checkpoint = rx.requests.stream().filter(r -> r.body().contains("hookforge.checkpoint")).findFirst();
        assertThat(checkpoint).isPresent();
        assertThat(checkpoint.get().body()).contains("\"highest_assigned\":1");
      }
    }
  }
}
