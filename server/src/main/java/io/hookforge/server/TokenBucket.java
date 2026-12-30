package io.hookforge.server;

import java.util.function.LongSupplier;

/** Allows about perSecond permits per second, with a burst of one second. Thread-safe. */
final class TokenBucket {
  private final double perSecond;
  private final LongSupplier nanos;
  private double tokens;
  private long last;

  TokenBucket(double perSecond, LongSupplier nanos) {
    this.perSecond = perSecond;
    this.nanos = nanos;
    this.tokens = perSecond;
    this.last = nanos.getAsLong();
  }

  /** Takes up to max permits and returns how many were taken. */
  synchronized int take(int max) {
    long now = nanos.getAsLong();
    tokens = Math.min(perSecond, tokens + (now - last) / 1e9 * perSecond);
    last = now;
    int n = (int) Math.min(max, Math.floor(tokens));
    tokens -= n;
    return n;
  }
}
