package io.hookforge.receiver;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/** Standard Webhooks symmetric signing (HMAC-SHA256, "v1"). */
public final class Signing {
  private static final String PREFIX = "whsec_";

  private Signing() {}

  /** Returns "v1,&lt;base64 signature&gt;" for the content "id.timestamp.body". */
  public static String sign(String secret, String id, long timestamp, String body) {
    try {
      Mac mac = Mac.getInstance("HmacSHA256");
      mac.init(new SecretKeySpec(key(secret), "HmacSHA256"));
      byte[] sig = mac.doFinal((id + "." + timestamp + "." + body).getBytes(StandardCharsets.UTF_8));
      return "v1," + Base64.getEncoder().encodeToString(sig);
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }

  /** Headers to send. With several secrets (rotation) the signature header holds one signature per secret. */
  public static Map<String, String> headers(List<String> secrets, String id, long timestamp, String body) {
    if (id.contains(".")) throw new IllegalArgumentException("webhook id must not contain '.'");
    String sigs = String.join(" ", secrets.stream().map(s -> sign(s, id, timestamp, body)).toList());
    return Map.of("webhook-id", id, "webhook-timestamp", Long.toString(timestamp), "webhook-signature", sigs);
  }

  /** Header names are matched case-insensitively. True when any signature matches any secret and the timestamp is within tolerance. */
  public static boolean verify(List<String> secrets, Map<String, String> headers, String body, Duration tolerance, Instant now) {
    String id = header(headers, "webhook-id");
    String ts = header(headers, "webhook-timestamp");
    String sigs = header(headers, "webhook-signature");
    if (id == null || ts == null || sigs == null) return false;
    long t;
    try {
      t = Long.parseLong(ts);
    } catch (NumberFormatException e) {
      return false;
    }
    if (Math.abs(now.getEpochSecond() - t) > tolerance.toSeconds()) return false;
    boolean ok = false;
    for (String secret : secrets) {
      byte[] expected = sign(secret, id, t, body).getBytes(StandardCharsets.UTF_8);
      for (String candidate : sigs.split(" ")) {
        ok |= MessageDigest.isEqual(expected, candidate.getBytes(StandardCharsets.UTF_8));
      }
    }
    return ok;
  }

  private static String header(Map<String, String> headers, String name) {
    for (Map.Entry<String, String> e : headers.entrySet()) {
      if (e.getKey().equalsIgnoreCase(name)) return e.getValue();
    }
    return null;
  }

  private static byte[] key(String secret) {
    if (!secret.startsWith(PREFIX)) throw new IllegalArgumentException("secret must start with whsec_");
    return Base64.getDecoder().decode(secret.substring(PREFIX.length()));
  }
}
