import { createHmac, timingSafeEqual } from "node:crypto";

const PREFIX = "whsec_";

function key(secret: string): Buffer {
  if (!secret.startsWith(PREFIX)) throw new Error("secret must start with whsec_");
  return Buffer.from(secret.slice(PREFIX.length), "base64");
}

/** Standard Webhooks symmetric signature: "v1," + base64(HMAC-SHA256(key, "id.timestamp.body")). */
export function sign(secret: string, id: string, timestamp: number, body: string): string {
  const mac = createHmac("sha256", key(secret)).update(`${id}.${timestamp}.${body}`).digest("base64");
  return `v1,${mac}`;
}

export function headers(secrets: string[], id: string, timestamp: number, body: string): Record<string, string> {
  if (id.includes(".")) throw new Error("webhook id must not contain '.'");
  return {
    "webhook-id": id,
    "webhook-timestamp": String(timestamp),
    "webhook-signature": secrets.map((s) => sign(s, id, timestamp, body)).join(" "),
  };
}

function header(h: Record<string, string | undefined>, name: string): string | undefined {
  for (const [k, v] of Object.entries(h)) if (k.toLowerCase() === name) return v;
  return undefined;
}

/** True when any signature matches any secret and the timestamp is within toleranceSeconds of nowSeconds. */
export function verify(
  secrets: string[],
  h: Record<string, string | undefined>,
  body: string,
  toleranceSeconds = 300,
  nowSeconds = Math.floor(Date.now() / 1000),
): boolean {
  const id = header(h, "webhook-id");
  const ts = header(h, "webhook-timestamp");
  const sigs = header(h, "webhook-signature");
  if (!id || !ts || !sigs || !/^\d+$/.test(ts)) return false;
  const t = Number(ts);
  if (Math.abs(nowSeconds - t) > toleranceSeconds) return false;
  let ok = false;
  for (const secret of secrets) {
    const expected = Buffer.from(sign(secret, id, t, body));
    for (const candidate of sigs.split(" ")) {
      const c = Buffer.from(candidate);
      if (c.length === expected.length && timingSafeEqual(c, expected)) ok = true;
    }
  }
  return ok;
}
