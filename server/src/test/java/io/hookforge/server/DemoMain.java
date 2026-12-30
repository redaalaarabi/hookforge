package io.hookforge.server;

import io.hookforge.receiver.HttpRedelivery;
import io.hookforge.receiver.Receiver;
import java.time.Duration;
import java.util.List;
import java.util.Random;

/**
 * Demo: embedded PostgreSQL, relay, dispatcher, checkpoints, the API on port 18080 (admin token "demo-token"),
 * and a receiver that acknowledges with 200 but silently drops about 5% of events and fails 5% with HTTP 500.
 * The receiver repairs the gaps it finds every 5 seconds. Open the dashboard to watch.
 */
public final class DemoMain {
  private DemoMain() {}

  public static void main(String[] args) throws Exception {
    TestDb db = TestDb.reset();
    String secret = new Endpoints(db.jdbc).create("demo", "http://x/");
    var rxDs = TestDb.freshDatabase("demo_receiver");
    var receiver = new Receiver(rxDs, List.of(secret), Duration.ofMinutes(5));
    receiver.createTables();
    Random rnd = new Random();
    var http = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
    http.createContext("/", ex -> {
      String body = new String(ex.getRequestBody().readAllBytes());
      var h = new java.util.HashMap<String, String>();
      ex.getRequestHeaders().forEach((k, v) -> h.put(k.toLowerCase(), v.get(0)));
      int code = 200;
      try {
        receiver.handle(h, body, (c, m) -> {
          if (rnd.nextInt(100) < 5) throw new IllegalStateException("silently dropped");
        });
      } catch (IllegalStateException e) {
        code = 200;
      } catch (Exception e) {
        code = 500;
      }
      if (code == 200 && rnd.nextInt(100) < 5) code = 500;
      ex.sendResponseHeaders(code, -1);
      ex.close();
    });
    http.start();
    db.jdbc.sql("UPDATE endpoint SET url = ?").param("http://127.0.0.1:" + http.getAddress().getPort() + "/hook").update();
    var api = new ApiServer(db.jdbc, new Replay(db.jdbc), new java.net.InetSocketAddress("127.0.0.1", 18080), "demo-token");
    var relay = new Relay(db.jdbc, db.tx);
    var dispatcher = new Dispatcher(db.jdbc, db.tx, new Dispatcher.Config(Duration.ofSeconds(30), Duration.ofSeconds(10), 4, n -> Duration.ofSeconds(2), 50, 5, Duration.ofSeconds(10), 50));
    dispatcher.start(Duration.ofMillis(50));
    var checkpoints = new Checkpoints(db.jdbc);
    var redelivery = new HttpRedelivery("http://127.0.0.1:" + api.port(), "demo", secret);
    long[] versions = new long[20];
    System.out.println("demo running; API on http://127.0.0.1:18080");
    for (long tick = 0;; tick++) {
      long finalTick = tick;
      int e = rnd.nextInt(20);
      int ent = e;
      long ver0 = ++versions[e];
      long ver = ver0;
      db.tx.executeWithoutResult(t -> Outbox.append(db.jdbc, new Event("evt_" + finalTick, "order.updated", "order_" + ent, ver, "{\"n\":" + finalTick + "}")));
      relay.runOnce(100);
      if (tick % 25 == 24) checkpoints.sendAll();
      if (tick % 25 == 24) receiver.repair("live", redelivery);
      Thread.sleep(200);
    }
  }
}
