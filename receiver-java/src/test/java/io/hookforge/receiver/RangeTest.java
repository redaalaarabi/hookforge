package io.hookforge.receiver;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;

class RangeTest {
  @Test
  void compressesRuns() {
    assertThat(Range.compress(List.of(1L, 2L, 3L, 7L, 9L, 10L))).containsExactly(new Range(1, 3), new Range(7, 7), new Range(9, 10));
    assertThat(Range.compress(List.of())).isEmpty();
  }
}
