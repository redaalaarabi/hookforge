package io.hookforge.server;

import static org.assertj.core.api.Assertions.assertThat;

import io.hookforge.receiver.Receiver;
import io.hookforge.receiver.Signing;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class ReceiverVersionTest {
  static final String SECRET = "whsec_" + java.util.Base64.getEncoder().encodeToString("0123456789abcdef0123456789abcdef".getBytes());

  @Test
  void olderEntityVersionIsRecordedButNotApplied() throws Exception {
    TestDb.reset();
    var ds = TestDb.freshDatabase("rx_version");
    var r = new Receiver(ds, List.of(SECRET), Duration.ofMinutes(5));
    r.createTables();
    List<Long> applied = new ArrayList<>();
    assertThat(send(r, 2, 2, applied)).isEqualTo(Receiver.Outcome.PROCESSED);
    assertThat(send(r, 1, 1, applied)).isEqualTo(Receiver.Outcome.STALE);
    assertThat(send(r, 1, 1, applied)).isEqualTo(Receiver.Outcome.DUPLICATE);
    assertThat(applied).containsExactly(2L);
    assertThat(r.missing("live")).isEmpty();
  }

  static Receiver.Outcome send(Receiver r, long seq, long version, List<Long> applied) throws Exception {
    String body = "{\"type\":\"t\",\"event_id\":\"e" + seq + "\",\"lane\":\"live\",\"seq\":" + seq + ",\"entity_id\":\"o1\",\"entity_version\":" + version + ",\"data\":{}}";
    var h = Signing.headers(List.of(SECRET), "e" + seq, Instant.now().getEpochSecond(), body);
    return r.handle(h, body, (c, m) -> applied.add(m.entityVersion()));
  }
}
