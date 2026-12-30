package io.hookforge.receiver;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/** Calls the sender's redeliver endpoint, signed with the endpoint secret. */
public final class HttpRedelivery implements Redelivery {
  private final String apiBase;
  private final String endpointId;
  private final String secret;
  private final HttpClient http = HttpClient.newHttpClient();

  /** apiBase is e.g. "https://hooks.example.com"; endpointId is the id the sender gave you. */
  public HttpRedelivery(String apiBase, String endpointId, String secret) {
    this.apiBase = apiBase;
    this.endpointId = endpointId;
    this.secret = secret;
  }

  /** Sends as many requests as needed to stay within the sender's per-request limits. Stops at the first failure. */
  @Override
  public void request(String lane, List<Range> ranges) throws Exception {
    for (List<Range> batch : Range.batches(ranges)) send(lane, batch);
  }

  private void send(String lane, List<Range> ranges) throws Exception {
    var json = JsonMapper.builder().build();
    ObjectNode n = json.createObjectNode();
    n.put("lane", lane);
    n.put("dry_run", false);
    ArrayNode arr = n.putArray("ranges");
    for (Range r : ranges) arr.addArray().add(r.from()).add(r.to());
    String body = json.writeValueAsString(n);
    var headers = Signing.headers(List.of(secret), "req_" + UUID.randomUUID().toString().replace("-", ""), Instant.now().getEpochSecond(), body);
    HttpRequest.Builder req = HttpRequest.newBuilder(URI.create(apiBase + "/api/endpoints/" + endpointId + "/redeliver"))
        .timeout(Duration.ofSeconds(10)).header("content-type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body));
    headers.forEach(req::header);
    var res = http.send(req.build(), HttpResponse.BodyHandlers.ofString());
    if (res.statusCode() / 100 != 2) throw new IllegalStateException("redeliver failed: HTTP " + res.statusCode());
  }
}
