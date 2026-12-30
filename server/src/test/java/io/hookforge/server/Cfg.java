package io.hookforge.server;

import java.time.Duration;
import java.util.function.IntFunction;

final class Cfg {
  private Cfg() {}

  /** Test config with the circuit breaker effectively off and replay unthrottled. */
  static Dispatcher.Config of(Duration lease, Duration timeout, int maxAttempts, IntFunction<Duration> backoff, int batch) {
    return new Dispatcher.Config(lease, timeout, maxAttempts, backoff, batch, 1_000_000, Duration.ofSeconds(1), 100_000);
  }
}
