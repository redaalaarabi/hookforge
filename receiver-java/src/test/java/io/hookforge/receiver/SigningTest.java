package io.hookforge.receiver;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SigningTest {
  // Key bytes are "0123456789abcdef0123456789abcdef". The expected value was produced with:
  // python3 hmac.new(key, b'msg_1.1700000000.{"a":1}', sha256), base64-encoded
  static final String SECRET = "whsec_" + Base64.getEncoder().encodeToString("0123456789abcdef0123456789abcdef".getBytes());
  static final String EXPECTED = "v1,rkwp5YuvdrMkcu0ZhuMsXoTg44mHAr1Q0+FFgFpXsjY=";

  @Test
  void signatureMatchesIndependentHmac() {
    assertThat(Signing.sign(SECRET, "msg_1", 1700000000L, "{\"a\":1}")).isEqualTo(EXPECTED);
  }

  @Test
  void verifiesAndRejectsTamperedBody() {
    long ts = Instant.now().getEpochSecond();
    Map<String, String> h = Signing.headers(List.of(SECRET), "msg_1", ts, "{\"a\":1}");
    assertThat(Signing.verify(List.of(SECRET), h, "{\"a\":1}", Duration.ofMinutes(5), Instant.now())).isTrue();
    assertThat(Signing.verify(List.of(SECRET), h, "{\"a\":2}", Duration.ofMinutes(5), Instant.now())).isFalse();
  }

  @Test
  void rejectsOldAndFutureTimestamps() {
    Instant now = Instant.now();
    Map<String, String> old = Signing.headers(List.of(SECRET), "m", now.minusSeconds(600).getEpochSecond(), "x");
    Map<String, String> future = Signing.headers(List.of(SECRET), "m", now.plusSeconds(600).getEpochSecond(), "x");
    assertThat(Signing.verify(List.of(SECRET), old, "x", Duration.ofMinutes(5), now)).isFalse();
    assertThat(Signing.verify(List.of(SECRET), future, "x", Duration.ofMinutes(5), now)).isFalse();
  }

  @Test
  void rotationSignsWithBothSecretsAndEitherVerifies() {
    String oldSecret = "whsec_" + Base64.getEncoder().encodeToString("another-secret-another-secret".getBytes());
    long ts = Instant.now().getEpochSecond();
    Map<String, String> h = Signing.headers(List.of(SECRET, oldSecret), "m", ts, "x");
    assertThat(h.get("webhook-signature").split(" ")).hasSize(2);
    assertThat(Signing.verify(List.of(oldSecret), h, "x", Duration.ofMinutes(5), Instant.now())).isTrue();
    assertThat(Signing.verify(List.of(SECRET), h, "x", Duration.ofMinutes(5), Instant.now())).isTrue();
  }

  @Test
  void rejectsMissingHeadersAndWrongSecret() {
    assertThat(Signing.verify(List.of(SECRET), Map.of(), "x", Duration.ofMinutes(5), Instant.now())).isFalse();
    long ts = Instant.now().getEpochSecond();
    Map<String, String> h = Signing.headers(List.of(SECRET), "m", ts, "x");
    String other = "whsec_" + Base64.getEncoder().encodeToString("zzzzzzzzzzzzzzzzzzzzzzzz".getBytes());
    assertThat(Signing.verify(List.of(other), h, "x", Duration.ofMinutes(5), Instant.now())).isFalse();
  }
}
