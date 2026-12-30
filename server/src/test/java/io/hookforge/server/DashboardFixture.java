package io.hookforge.server;

/**
 * Starts an embedded PostgreSQL, loads fixed dashboard data and serves the API on port 18080 with admin token
 * "test-token". Used by the Playwright tests. Nothing here sends HTTP deliveries.
 */
public final class DashboardFixture {
  private DashboardFixture() {}

  public static void main(String[] args) throws Exception {
    TestDb db = TestDb.reset();
    var endpoints = new Endpoints(db.jdbc);
    for (String id : new String[] {"alpha", "beta", "gamma", "delta"}) endpoints.create(id, "http://127.0.0.1:1/" + id);
    for (int i = 0; i < 6; i++) {
      int k = i;
      db.tx.executeWithoutResult(s -> Outbox.append(db.jdbc, new Event("evt_" + k, "order.updated", "order_" + (k % 3), k / 3 + 1, "{\"n\":" + k + "}")));
    }
    new Relay(db.jdbc, db.tx).runOnce(100);
    // alpha: 1-2 delivered, 3-4 dead, 5-6 waiting.
    db.jdbc.sql("UPDATE delivery SET status = 'done' WHERE endpoint_id = 'alpha' AND seq IN (1, 2)").update();
    db.jdbc.sql("UPDATE delivery SET status = 'dead', attempts = 8 WHERE endpoint_id = 'alpha' AND seq IN (3, 4)").update();
    db.jdbc.sql("INSERT INTO attempt (delivery_id, endpoint_id, status_code, error) SELECT id, endpoint_id, 503, NULL FROM delivery WHERE endpoint_id = 'alpha' AND seq = 3").update();
    db.jdbc.sql("INSERT INTO attempt (delivery_id, endpoint_id, status_code, error) SELECT id, endpoint_id, NULL, 'HttpTimeoutException: request timed out' FROM delivery WHERE endpoint_id = 'alpha' AND seq = 4").update();
    // beta: everything delivered.
    db.jdbc.sql("UPDATE delivery SET status = 'done' WHERE endpoint_id = 'beta'").update();
    // gamma: circuit open.
    db.jdbc.sql("UPDATE endpoint SET consecutive_failures = 5, circuit_open_until = now() + interval '1 day' WHERE id = 'gamma'").update();
    // delta: three dead letters, used by the replay test. Replaying does not send anything in this fixture.
    db.jdbc.sql("UPDATE delivery SET status = 'dead', attempts = 8 WHERE endpoint_id = 'delta' AND seq IN (2, 3, 4)").update();
    db.jdbc.sql("UPDATE delivery SET status = 'done' WHERE endpoint_id = 'delta' AND seq IN (1, 5, 6)").update();
    var api = new ApiServer(db.jdbc, new Replay(db.jdbc), 18080, "test-token");
    System.out.println("fixture ready on port " + api.port());
    Thread.currentThread().join();
  }
}
