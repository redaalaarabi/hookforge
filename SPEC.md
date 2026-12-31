# hookforge: specification

Webhook delivery from a PostgreSQL outbox where the receiver can **prove that
nothing is missing**, and where a failing delivery blocks only the entity it
belongs to.

## Problem

Webhook senders deliver at least once, retry for a while, then stop. The
receiver cannot tell that an event never arrived. Common ordering modes block
the whole endpoint when one delivery fails.

Related documentation:
[RevenueCat webhooks](https://www.revenuecat.com/docs/integrations/webhooks),
[ElevenLabs webhooks](https://elevenlabs.io/docs/eleven-api/resources/webhooks),
[Resend retries and replays](https://resend.com/docs/webhooks/retries-and-replays),
[Svix FIFO](https://www.svix.com/blog/fifo-ordered-webhooks-delivery/),
[Standard Webhooks](https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md).

## Design

- **Outbox.** The business change and the event are written in one transaction. The relay claims unprocessed rows with `FOR UPDATE SKIP LOCKED`. Polling by `id > last_seen` alone would skip rows that commit late, so where the relay starts from a remembered id it also rereads the rows of every transaction that had not finished when it last looked.
- **Gapless sequence.** At fan-out, after subscription filtering, assign a sequence per (endpoint, lane) from a counter table that only one relay writes at a time, in the same transaction. A Postgres `SEQUENCE` leaves gaps on rollback and cannot be used.
- **Checkpoints.** Periodically send a signed message with the highest assigned sequence and the ranges still pending. The receiver computes `missing = assigned - received - pending`, so a lost final event is also found.
- **Receiver library** (Java and TypeScript). Records the sequence in the same transaction as its side effect, reports missing ranges, and requests redelivery.
- **Entity ordering.** At most one delivery in flight per (endpoint, entity). Other entities continue. Each event carries an entity version so a late request cannot overwrite newer state.
- **Isolation.** Per-endpoint concurrency cap, circuit breaker, and separate live, retry and replay lanes. Attempt history is partitioned by time and the ready table stays small.
- **Signing.** Standard Webhooks headers, HMAC-SHA256, timestamp tolerance, secret rotation.
- **Replay.** Preview first, same `webhook-id`, fresh timestamp, rate limited. Dead letters are inspectable.
- **Order reconciliation.** A fake payment provider drops events. A job compares its list API with local orders over overlapping windows and repairs the difference.

## What it cannot guarantee

- Exactly-once delivery over HTTP. A timeout can hide a success.
- Arrival order when a timed-out request lands late.
- Completeness checks for receivers without the library.
- Delivery after retention expires, or to a permanently dead endpoint.
- Capture of writes that bypass the outbox.
- That a `2xx` means the receiver processed the event.

## Fault and benchmark plan

The plan is Docker Compose with fixed CPU and memory limits, three runs of each
measurement, and the hardware and spread reported. The criteria below are
targets, not results. The [README](README.md) reports what was measured and how
it differs from this plan.

| Test | Pass criterion or measurement |
|---|---|
| Kill the dispatcher 100 times mid-flight | 0 events lost; report duplicate rate |
| Crash between commit and relay | 0 lost |
| Receiver returns 200 and discards 1% | All detected and repaired; p95 detection time |
| Drop the final N events | Checkpoint detects all |
| Transactions commit out of order | A naive cursor loses rows, this design loses none |
| 1 of 200 endpoints hangs 30 s with 30% of traffic | Healthy p99 at most 2x baseline |
| Unordered vs entity FIFO vs endpoint FIFO | Deliveries per second and p99 |
| 15-minute open `REPEATABLE READ` transaction under load | Dead tuples, table size, claim p99 |
| Replay 10,000 during live traffic | Live p99 change; 0 stale overwrites |

## Milestones

Each ends with its tests passing in CI.

1. Outbox, relay, dispatcher, signing, crash tests.
2. Sequences, checkpoints, receiver library, gap repair.
3. Entity ordering, isolation, circuit breaker.
4. Order reconciliation with the fake provider.
5. Dashboard: endpoint health, gap timeline, replay. Playwright tests including keyboard navigation.
6. Benchmarks and a README with a one-command demo and result tables generated from committed result files.

## Stack

Java LTS with Spring Boot, plain SQL through `JdbcClient`, JDK `HttpClient`,
PostgreSQL 18, Testcontainers, Toxiproxy, k6, Next.js with TypeScript,
Playwright.
