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
}
