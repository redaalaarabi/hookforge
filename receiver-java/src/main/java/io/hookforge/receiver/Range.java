package io.hookforge.receiver;

import java.util.ArrayList;
import java.util.List;

/** Inclusive range of sequence numbers. */
public record Range(long from, long to) {
  /** Turns a sorted list of numbers into ranges. */
  public static List<Range> compress(List<Long> sorted) {
    List<Range> out = new ArrayList<>();
    long start = 0, prev = 0;
    boolean open = false;
    for (long v : sorted) {
      if (open && v == prev + 1) {
        prev = v;
      } else {
        if (open) out.add(new Range(start, prev));
        start = v;
        prev = v;
        open = true;
      }
    }
    if (open) out.add(new Range(start, prev));
    return out;
  }

  /** The sender's limits for one redeliver request. */
  public static final int MAX_RANGES_PER_REQUEST = 100;
  public static final long MAX_SEQUENCES_PER_REQUEST = 10_000;

  /** Splits ranges into batches that each stay within the limits of one redeliver request. */
  public static List<List<Range>> batches(List<Range> ranges) {
    List<List<Range>> out = new ArrayList<>();
    List<Range> batch = new ArrayList<>();
    long size = 0;
    for (Range r : ranges) {
      long from = r.from();
      while (from <= r.to()) {
        if (batch.size() == MAX_RANGES_PER_REQUEST || size == MAX_SEQUENCES_PER_REQUEST) {
          out.add(batch);
          batch = new ArrayList<>();
          size = 0;
        }
        long to = Math.min(r.to(), from + (MAX_SEQUENCES_PER_REQUEST - size) - 1);
        batch.add(new Range(from, to));
        size += to - from + 1;
        from = to + 1;
      }
    }
    if (!batch.isEmpty()) out.add(batch);
    return out;
  }
}
