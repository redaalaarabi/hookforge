package io.hookforge.server;

import com.sun.net.httpserver.HttpServer;
import io.hookforge.receiver.Signing;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.function.Function;

/** A local HTTP server that records every request and answers with a configurable status. */
final class TestReceiver implements AutoCloseable {
  record Request(Map<String, String> headers, String body, boolean signatureValid) {
    String webhookId() {
      return headers.get("webhook-id");
    }
  }

  final List<Request> requests = Collections.synchronizedList(new ArrayList<>());
  /** Decides the status code for a request. Default: 200. */
  volatile Function<Request, Integer> responder = r -> 200;
  private final HttpServer server;
  private final List<String> secrets;

  TestReceiver(List<String> secrets) {
    this.secrets = secrets;
    try {
      server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
    server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    server.createContext("/", ex -> {
      String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
      Map<String, String> h = new HashMap<>();
      ex.getRequestHeaders().forEach((k, v) -> h.put(k.toLowerCase(), v.get(0)));
      boolean ok = Signing.verify(this.secrets, h, body, Duration.ofMinutes(5), Instant.now());
      Request r = new Request(h, body, ok);
      requests.add(r);
      int code = responder.apply(r);
      ex.sendResponseHeaders(code, -1);
      ex.close();
    });
    server.start();
  }

  String url() {
    return "http://127.0.0.1:" + server.getAddress().getPort() + "/hook";
  }

  @Override
  public void close() {
    server.stop(0);
  }
}
