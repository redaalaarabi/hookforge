package io.hookforge.server;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

class AdminApiTest {
  TestDb db;
  ApiServer api;
  HttpClient http = HttpClient.newHttpClient();

  @BeforeEach
  void setUp() throws Exception {
    db = TestDb.reset();
    new Endpoints(db.jdbc).create("alpha", "http://127.0.0.1:1/");
    new Endpoints(db.jdbc).create("beta", "http://127.0.0.1:1/");
    for (int i = 0; i < 6; i++) {
      int k = i;
      db.tx.executeWithoutResult(s -> Outbox.append(db.jdbc, new Event("e" + k, "t", "x" + k, 1, "{}")));
    }
    new Relay(db.jdbc, db.tx).runOnce(100);
    db.jdbc.sql("UPDATE delivery SET status = 'done' WHERE endpoint_id = 'alpha' AND seq IN (1, 2)").update();
    db.jdbc.sql("UPDATE delivery SET status = 'dead', attempts = 8 WHERE endpoint_id = 'alpha' AND seq IN (3, 4)").update();
    db.jdbc.sql("INSERT INTO attempt (delivery_id, endpoint_id, status_code, error) SELECT id, endpoint_id, 503, NULL FROM delivery WHERE endpoint_id = 'alpha' AND seq = 3").update();
    api = new ApiServer(db.jdbc, new Replay(db.jdbc), 0, "s3cret");
  }

  @AfterEach
  void tearDown() {
    api.close();
  }

  HttpResponse<String> call(String method, String path, String token, String body) throws Exception {
    var b = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + path)).timeout(Duration.ofSeconds(5))
        .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
    if (token != null) b.header("authorization", "Bearer " + token);
    return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
  }

  JsonNode json(HttpResponse<String> r) {
    assertThat(r.statusCode()).as(r.body()).isEqualTo(200);
    return Envelope.parse(r.body());
  }

  @Test
  void adminRoutesNeedTheToken() throws Exception {
    assertThat(call("GET", "/api/admin/endpoints", null, null).statusCode()).isEqualTo(401);
    assertThat(call("GET", "/api/admin/endpoints", "wrong", null).statusCode()).isEqualTo(401);
    assertThat(call("GET", "/api/admin/endpoints", "s3cret", null).statusCode()).isEqualTo(200);
  }

  @Test
  void adminRoutesAreOffWithoutAConfiguredToken() throws Exception {
    try (var open = new ApiServer(db.jdbc, new Replay(db.jdbc), 0, "")) {
      var r = http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + open.port() + "/api/admin/endpoints")).build(), HttpResponse.BodyHandlers.ofString());
      assertThat(r.statusCode()).isEqualTo(404);
    }
  }

  @Test
  void endpointListShowsHealthCounts() throws Exception {
    JsonNode list = json(call("GET", "/api/admin/endpoints", "s3cret", null));
    JsonNode alpha = list.get(0);
    assertThat(alpha.path("id").asString()).isEqualTo("alpha");
    assertThat(alpha.path("highest_seq").asLong()).isEqualTo(6);
    assertThat(alpha.path("done").asLong()).isEqualTo(2);
    assertThat(alpha.path("dead").asLong()).isEqualTo(2);
    assertThat(alpha.path("ready").asLong()).isEqualTo(2);
    assertThat(alpha.path("circuit").asString()).isEqualTo("closed");
  }

  @Test
  void timelineListsOpenGaps() throws Exception {
    JsonNode t = json(call("GET", "/api/admin/endpoints/alpha/timeline", "s3cret", null));
    assertThat(t.path("highest_seq").asLong()).isEqualTo(6);
    assertThat(t.path("open")).hasSize(2);
    assertThat(t.path("open").get(0).path("status").asString()).isEqualTo("dead");
    assertThat(t.path("open").get(0).path("from").asLong()).isEqualTo(3);
    assertThat(t.path("open").get(0).path("to").asLong()).isEqualTo(4);
    assertThat(t.path("open").get(1).path("status").asString()).isEqualTo("pending");
    assertThat(t.path("minutes")).hasSize(1);
  }

  @Test
  void deadLettersShowLastAttempt() throws Exception {
    JsonNode d = json(call("GET", "/api/admin/endpoints/alpha/dead-letters", "s3cret", null));
    assertThat(d).hasSize(2);
    assertThat(d.get(0).path("seq").asLong()).isEqualTo(3);
    assertThat(d.get(0).path("last_status_code").asInt()).isEqualTo(503);
    assertThat(d.get(1).path("last_status_code").isNull()).isTrue();
  }

  @Test
  void replayPreviewChangesNothingAndConfirmRequeues() throws Exception {
    JsonNode preview = json(call("POST", "/api/admin/endpoints/alpha/replay", "s3cret", "{\"from\":1,\"to\":6,\"dry_run\":true}"));
    assertThat(preview.path("count").asInt()).isEqualTo(4);
    assertThat(db.jdbc.sql("SELECT count(*) FROM delivery WHERE endpoint_id = 'alpha' AND status = 'ready'").query(Long.class).single()).isEqualTo(2);

    JsonNode done = json(call("POST", "/api/admin/endpoints/alpha/replay", "s3cret", "{\"from\":1,\"to\":6,\"dry_run\":false}"));
    assertThat(done.path("count").asInt()).isEqualTo(4);
    assertThat(db.jdbc.sql("SELECT count(*) FROM delivery WHERE endpoint_id = 'alpha' AND status = 'ready' AND lane = 'replay'").query(Long.class).single()).isEqualTo(4);
  }

  @Test
  void replayDefaultsToPreviewAndRejectsHugeRanges() throws Exception {
    JsonNode r = json(call("POST", "/api/admin/endpoints/alpha/replay", "s3cret", "{\"from\":1,\"to\":6}"));
    assertThat(r.path("dry_run").asBoolean()).isTrue();
    assertThat(call("POST", "/api/admin/endpoints/alpha/replay", "s3cret", "{\"from\":1,\"to\":50000,\"dry_run\":false}").statusCode()).isEqualTo(400);
  }

  @org.junit.jupiter.api.Test
  void canListenOnLoopbackOnly() throws Exception {
    var address = new java.net.InetSocketAddress("127.0.0.1", 0);
    try (var local = new ApiServer(db.jdbc, new Replay(db.jdbc), address, "tok")) {
      org.junit.jupiter.api.Assertions.assertTrue(local.address().getAddress().isLoopbackAddress());
    }
  }
}
