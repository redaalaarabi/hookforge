import assert from "node:assert/strict";
import { test } from "node:test";
import { MemoryStore, Receiver, headers, sign, verify } from "../src/index.ts";

// Same key and expected value as SigningTest.java, so both libraries agree on the bytes.
const SECRET = "whsec_" + Buffer.from("0123456789abcdef0123456789abcdef").toString("base64");

test("signature matches the value produced by the Java test (independent HMAC)", () => {
  assert.equal(sign(SECRET, "msg_1", 1700000000, '{"a":1}'), "v1,rkwp5YuvdrMkcu0ZhuMsXoTg44mHAr1Q0+FFgFpXsjY=");
});

test("verify rejects tampering, old timestamps and wrong secrets; accepts either rotated secret", () => {
  const now = Math.floor(Date.now() / 1000);
  const other = "whsec_" + Buffer.from("another-secret-another-secret").toString("base64");
  const h = headers([SECRET, other], "m", now, "x");
  assert.equal(verify([SECRET], h, "x"), true);
  assert.equal(verify([other], h, "x"), true);
  assert.equal(verify([SECRET], h, "y"), false);
  assert.equal(verify([SECRET], headers([SECRET], "m", now - 600, "x"), "x"), false);
  assert.equal(verify([other], headers([SECRET], "m", now, "x"), "x"), false);
  assert.equal(verify([SECRET], {}, "x"), false);
});

function msg(seq: number) {
  return JSON.stringify({ type: "t", event_id: `e${seq}`, lane: "live", seq, entity_id: `x${seq}`, entity_version: 1, data: {} });
}
function send(r: Receiver<any>, body: string, effect: (...a: any[]) => Promise<void> = async () => {}) {
  return r.handle(headers([SECRET], "id" + Math.random().toString(36).slice(2), Math.floor(Date.now() / 1000), body), body, effect);
}

test("records sequence with the effect, ignores duplicates, rolls back when the effect throws", async () => {
  const store = new MemoryStore();
  const r = new Receiver(store, [SECRET]);
  let applied = 0;
  assert.equal(await send(r, msg(1), async () => void applied++), "processed");
  assert.equal(await send(r, msg(1), async () => void applied++), "duplicate");
  assert.equal(applied, 1);
  await assert.rejects(send(r, msg(2), async () => { throw new Error("db down"); }));
  assert.equal(await store.hasReceived("live", 2), false);
  assert.equal(await send(r, msg(2)), "processed");
});

test("missing = assigned - received - pending, including lost final events", async () => {
  const r = new Receiver(new MemoryStore(), [SECRET]);
  for (const s of [1, 2, 5, 6]) await send(r, msg(s));
  const cp = JSON.stringify({ type: "hookforge.checkpoint", lane: "live", highest_assigned: 10, pending: [[7, 7]] });
  assert.equal(await send(r, cp), "checkpoint");
  assert.deepEqual(await r.missing("live"), [[3, 4], [8, 10]]);
  let asked: unknown;
  await r.repair("live", async (_l, ranges) => void (asked = ranges));
  assert.deepEqual(asked, [[3, 4], [8, 10]]);
});

test("bad signature and malformed bodies are refused", async () => {
  const r = new Receiver(new MemoryStore(), [SECRET]);
  assert.equal(await r.handle({}, msg(1), async () => {}), "bad_signature");
  assert.equal(await send(r, "not json"), "bad_message");
});

test("an older entity version arriving late is recorded but not applied", async () => {
  const r = new Receiver(new MemoryStore(), [SECRET]);
  const body = (seq: number, v: number) => JSON.stringify({ type: "t", event_id: `e${seq}`, lane: "live", seq, entity_id: "o1", entity_version: v, data: {} });
  const applied: number[] = [];
  const fx = async (_tx: unknown, m: { entityVersion: number }) => void applied.push(m.entityVersion);
  assert.equal(await send(r, body(2, 2), fx), "processed");
  assert.equal(await send(r, body(1, 1), fx), "stale");
  assert.deepEqual(applied, [2]);
  await send(r, JSON.stringify({ type: "hookforge.checkpoint", lane: "live", highest_assigned: 2, pending: [] }));
  assert.deepEqual(await r.missing("live"), []);
});

test("repair splits requests to the sender's limits of 100 ranges and 10,000 sequences", async () => {
  const r = new Receiver(new MemoryStore(), [SECRET]);
  // Receive every even sequence up to 300 (150 gaps), then assign 11,000 more that never arrive.
  for (let s = 2; s <= 300; s += 2) await send(r, msg(s));
  await send(r, JSON.stringify({ type: "hookforge.checkpoint", lane: "live", highest_assigned: 11300, pending: [] }));
  const calls: [number, number][][] = [];
  const asked = await r.repair("live", async (_l, ranges) => void calls.push(ranges));
  const size = (rs: [number, number][]) => rs.reduce((n, [a, b]) => n + b - a + 1, 0);
  for (const c of calls) {
    assert.ok(c.length <= 100, `${c.length} ranges in one request`);
    assert.ok(size(c) <= 10_000, `${size(c)} sequences in one request`);
  }
  assert.equal(size(calls.flat()), size(asked));
  assert.equal(size(asked), 150 + 11_000);
});
