package io.hookforge.server.orders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.hookforge.server.TestDb;
import io.hookforge.server.demo.FakeProvider;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ReconcilerTest {
  TestDb db;
  OrderService service;
  AtomicLong clock = new AtomicLong(1_000_000);
  FakeProvider provider;

  @BeforeEach
  void setUp() {
    db = TestDb.reset();
    service = new OrderService(db.jdbc, db.tx);
  }

  @AfterEach
  void tearDown() {
    if (provider != null) provider.close();
  }

  FakeProvider provider(double dropRate, long visibleDelayMs) throws IOException {
    provider = new FakeProvider(clock::get, p -> service.apply(p, "webhook"), dropRate, visibleDelayMs, 11);
    return provider;
  }

  Reconciler reconciler(Duration overlap, int pageSize) {
    return new Reconciler(db.jdbc, service, provider.url(), overlap, pageSize, 3, clock::get);
  }

  /** Local orders must equal the provider's records exactly. */
  void assertInSync() {
    for (Payment p : provider.all()) {
      var row = db.jdbc.sql("SELECT status, version FROM orders WHERE id = ?").param(p.id()).query((rs, i) -> rs.getString(1) + "@" + rs.getLong(2)).optional();
      assertThat(row).as("order " + p.id()).contains(p.status() + "@" + p.version());
    }
    assertThat(db.jdbc.sql("SELECT count(*) FROM orders").query(Long.class).single()).isEqualTo(provider.all().size());
  }

  @Test
  void repairsDroppedCreatesAndDroppedUpdates() throws Exception {
    provider(0.15, 0);
    for (int i = 0; i < 400; i++) {
      clock.addAndGet(10);
      provider.upsert("pay_" + i, 1000 + i, "pending");
    }
    for (int i = 0; i < 400; i += 3) {
      clock.addAndGet(10);
      provider.upsert("pay_" + i, 1000 + i, "paid");
    }
    assertThat(provider.webhooksDropped).isPositive();
    long before = db.jdbc.sql("SELECT count(*) FROM orders").query(Long.class).single();
    assertThat(before).isLessThan(400);

    clock.addAndGet(10);
    var report = reconciler(Duration.ofMillis(500), 50).runOnce();
    assertInSync();
    assertThat(report.scanned()).isEqualTo(400);
    assertThat(report.pages()).as("paging used").isGreaterThan(1);
    System.out.println("reconcile-test: dropped webhooks=" + provider.webhooksDropped + " missing orders repaired=" + report.missing() + " stale orders repaired=" + report.stale());
  }

  @Test
  void secondRunChangesNothingAndWritesNoDuplicateEvents() throws Exception {
    provider(0.3, 0);
    for (int i = 0; i < 100; i++) {
      clock.addAndGet(5);
      provider.upsert("pay_" + i, 100, "paid");
    }
    clock.addAndGet(5);
    var r = reconciler(Duration.ofMillis(200), 40);
    r.runOnce();
    long events = db.jdbc.sql("SELECT count(*) FROM outbox").query(Long.class).single();
    clock.addAndGet(5);
    var second = r.runOnce();
    assertThat(second.missing() + second.stale()).isZero();
    assertThat(db.jdbc.sql("SELECT count(*) FROM outbox").query(Long.class).single()).isEqualTo(events);
    assertThat(db.jdbc.sql("SELECT count(DISTINCT event_id) FROM outbox").query(Long.class).single()).isEqualTo(events);
  }

  @Test
  void overlapPicksUpPaymentsTheListApiShowedLate() throws Exception {
    provider(1.0, 300); // every webhook dropped; list API shows a record 300 ms after its update
    clock.addAndGet(100);
    provider.upsert("late", 500, "paid");
    clock.addAndGet(100); // t+100: not visible yet
    var withOverlap = reconciler(Duration.ofMillis(1000), 50);
    assertThat(withOverlap.runOnce().scanned()).isZero();
    clock.addAndGet(400); // visible now; the window start is watermark - overlap, which covers the update time
    assertThat(withOverlap.runOnce().missing()).isEqualTo(1);
    assertInSync();
  }

  @Test
  void withoutOverlapAPaymentShownLateIsMissedForever() throws Exception {
    provider(1.0, 300);
    clock.addAndGet(100);
    provider.upsert("late", 500, "paid");
    clock.addAndGet(100);
    var noOverlap = reconciler(Duration.ZERO, 50);
    noOverlap.runOnce();
    clock.addAndGet(400);
    assertThat(noOverlap.runOnce().missing()).isZero();
    assertThat(db.jdbc.sql("SELECT count(*) FROM orders").query(Long.class).single()).isZero();
  }

  @Test
  void retriesProviderErrorsAndKeepsWatermarkWhenTheScanFails() throws Exception {
    provider(1.0, 0);
    clock.addAndGet(10);
    provider.upsert("p1", 1, "paid");
    clock.addAndGet(10);
    provider.failNextListRequests.set(2);
    assertThat(reconciler(Duration.ofMillis(100), 50).runOnce().missing()).as("two failures, third attempt succeeds").isEqualTo(1);

    clock.addAndGet(10);
    provider.upsert("p2", 1, "paid");
    clock.addAndGet(10);
    provider.failNextListRequests.set(100);
    long mark = db.jdbc.sql("SELECT watermark_ms FROM reconcile_state").query(Long.class).single();
    assertThatThrownBy(() -> reconciler(Duration.ofMillis(100), 50).runOnce()).isInstanceOf(IOException.class);
    assertThat(db.jdbc.sql("SELECT watermark_ms FROM reconcile_state").query(Long.class).single()).isEqualTo(mark);
    provider.failNextListRequests.set(0);
    assertThat(reconciler(Duration.ofMillis(100), 50).runOnce().missing()).isEqualTo(1);
  }

  @Test
  void webhookWithOlderVersionNeverOverwritesNewerOrder() {
    assertThat(service.apply(new Payment("p", 1, "refunded", 3, 30), "webhook")).isTrue();
    assertThat(service.apply(new Payment("p", 1, "paid", 2, 20), "webhook")).isFalse();
    assertThat(db.jdbc.sql("SELECT status FROM orders").query(String.class).single()).isEqualTo("refunded");
  }

  @Test
  void repairedOrdersReachTheOutboxWithTheProviderVersion() throws Exception {
    provider(1.0, 0);
    clock.addAndGet(10);
    provider.upsert("p1", 1, "pending");
    provider.upsert("p1", 1, "paid");
    clock.addAndGet(10);
    reconciler(Duration.ofMillis(100), 50).runOnce();
    assertThat(db.jdbc.sql("SELECT entity_id || '@' || entity_version FROM outbox").query(String.class).list()).containsExactly("p1@2");
  }
}
