# hookforge

Webhook delivery from a PostgreSQL outbox. A receiver that uses the receiver library can find out which events it never processed, including the last ones sent, and ask for them again. In the default ordering mode, a failing delivery holds back only later events of the same entity. An endpoint whose requests keep failing is also paused as a whole by its circuit breaker.

The version is 0.1.0 and no packages are published. [SPEC.md](SPEC.md) describes the problem, the design and the tests.

**Before relying on it:** the dashboard has no login. See [Limits](#limits).

## What is here

| Part | Where |
|---|---|
| Outbox, relay (`FOR UPDATE SKIP LOCKED`), dispatcher with leases, retries and dead letters | `server/` |
| [Standard Webhooks](https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md) symmetric signing (HMAC-SHA256), timestamp tolerance, secret rotation | `receiver-java/.../Signing.java`, `receiver-ts/src/signing.ts` |
| Per-endpoint sequence numbers without gaps, from a counter written by one relay at a time, assigned after subscription filtering | `Relay.java`, `V2__sequences.sql` |
| Checkpoints: highest sequence assigned plus the ranges still pending | `Checkpoints.java` |
| Java receiver: records the sequence in the same transaction as your side effect, computes missing ranges, requests redelivery | `receiver-java/` |
| TypeScript receiver: the same logic behind a storage interface that you implement | `receiver-ts/` |
| Entity FIFO, endpoint FIFO or unordered; concurrency cap; circuit breaker; live, retry and replay queues; replay rate limit | `Dispatcher.java` |
| Monthly partitions for attempt history | `Partitions.java` |
| Order reconciliation against a fake payment provider | `server/.../orders/`, `demo/FakeProvider.java` |
| Dashboard: endpoint health, open sequence ranges, dead letters, replay with preview | `dashboard/` (Next.js) |

`HookforgeApplication` runs the relay, dispatcher, checkpoint sender and HTTP API against your database (`HOOKFORGE_DB_URL`, `HOOKFORGE_DB_USER`, `HOOKFORGE_DB_PASSWORD`, `HOOKFORGE_API_PORT`, `HOOKFORGE_ADMIN_TOKEN`). There is no HTTP API for creating endpoints or publishing events: use `Endpoints.create` and `Outbox.append` from Java, the latter inside your business transaction. The ordering mode (default `entity`) and concurrency cap (default 8) are columns of the `endpoint` table, changed with SQL. No executable jar is packaged.

## How it behaves

**Delivery**

- Delivery is at least once. A timeout can hide a success, so receivers see duplicates. The receiver libraries drop them by sequence number.
- If a dispatcher dies, the deliveries it had claimed are sent again after their lease expires, 60 seconds by default. Until then they count against the endpoint's concurrency cap, so that endpoint can stall for up to the lease time.
- With the default settings a delivery is tried 8 times, with waits from 5 seconds up to 12 hours, then becomes a dead letter.
- Five consecutive network errors, timeouts, 5xx, 408 or 429 responses open the endpoint's circuit for 30 seconds. Then one delivery is sent as a probe.

**Ordering**

- In entity and endpoint FIFO modes the sender has at most one request per (endpoint, entity) open, replays included. A request that runs past its lease can be sent again while the first is still open.
- Replayed deliveries do not wait for the live queue, and the live queue does not wait for them beyond the one-request rule.
- Arrival order is not guaranteed when a timed-out request lands late.
- When a delivery becomes a dead letter, later events of its entity are sent. Replaying the dead letter afterwards does not overwrite newer state: the receiver records it and skips your side effect.
- The receiver applies an event only if its `entity_version` is higher than the last one applied for that `entity_id`. Every event of an entity therefore needs a higher version than the one before, across all event types.
- The sender orders events by outbox id, not by version. If the two disagree for an entity, for example because two transactions raced, the receiver skips the lower version when it arrives after the higher one.

**Finding what is missing**

- Gaps are found only by receivers that use the library, and only up to the last checkpoint received. The application sends checkpoints every 30 seconds by default. Your code decides when to call `repair`.
- A `2xx` response does not mean the receiver processed the event. A receiver that returns 200 and discards it is caught only by the checkpoint comparison.
- Each endpoint has one sequence, numbered in the `live` lane. Retries and replays keep the original number.
- Use one receiver database per endpoint. The library's tables are keyed by sequence number and entity, not by endpoint, so two endpoints sharing a database would discard each other's events as duplicates.
- Events cannot be redelivered after retention removes them. A permanently dead endpoint never receives them.
- Writes that bypass the outbox are not captured.

## Long-running transactions

PostgreSQL cannot remove old row versions while any transaction that could still see them is open, for example a long report or a forgotten `psql` session. An index scan that passes such a version has to read the table to find out that it is dead.

**What went wrong.** An earlier version looked for work from the start of its indexes every time. The dead entry of every delivery finished since the long transaction began was still there, so each lookup read more than the one before. In the 15-minute test that version finished 70521 to 95308 deliveries with the transaction open, against 450020 without it, and delivery p99 was 540 to 589 seconds (measured at commit `6cfedd6`). The current version finishes 450010 with it open, at a p99 of 26.94 to 28.67 ms ([tables below](#benchmarks)). Found with a transaction open:

- After four minutes, the claim and the search for endpoints with work each read more than 12000 pages per call, and the relay's counter update 771. All were still rising.
- The dispatcher locked each endpoint row `FOR UPDATE`, which conflicts with the lock PostgreSQL takes on that row when a delivery is inserted. A dispatcher skipped endpoints whose deliveries the relay was still inserting.
- Some runs also collapsed. After PostgreSQL gathered statistics at a moment when the queue was empty, it picked a plan for the claim that compares every pending delivery with every dead entry.
- These faults were there before the changes made during review: the claim from before them picks the same bad plan under the same statistics. The evidence is in [docs/long-snapshot](docs/long-snapshot/README.md).

**What changed.** Every frequent lookup now starts after the dead entries, so the pages it reads do not depend on how much has been finished.

- A dispatcher remembers, per endpoint, the sequence number to read from. This is safe for new deliveries because only one relay at a time adds them, in sequence order, so none can appear below a number already seen. Retries and replays are kept in separate queues, and a database trigger refuses to move a delivery back.
- Deliveries waiting behind a failing one of the same entity are remembered by number, so they do not hold that position back.
- A relay remembers which transactions had not finished when it last looked, and checks their rows again. A row that commits late is still found.
- The sequence counter gets a new row per relay batch instead of one row updated per event, and is read newest first.
- The endpoint row is locked `FOR NO KEY UPDATE`.
- The planner sometimes chose an index that was wrong for a lookup: a small-looking index on pending rows for a lookup by id, or a unique index over every delivery for a lookup of pending ones. It then read every dead entry. Lookups are now written, and indexes built, so that it cannot.

A restarted relay or dispatcher remembers nothing and reads from the start once.

**What it costs when no long transaction is open.** Comparing the result files with those measured at `6cfedd6` on the same machine:

- Delivery latency is a few milliseconds higher under a light, steady load. In the control phase of the open-transaction test, p50 went from 12.45-14.63 ms to 17.46-17.62 ms. In the baseline of the hung-endpoint test, p99 went from 16.65-17.57 ms to 23.63-24.29 ms. The hung-endpoint ratio below is lower than before because of this, not because the hung case improved.
- After a killed dispatcher, more requests are duplicates: 2.37 to 2.86 percent, against 0.71 to 2.08.
- A backlog drains faster, and replaying 10,000 deliveries no longer raises live p99.

A claim now runs more statements than before, which is the likely reason for the added latency. That has not been measured.

**What still gets worse while a transaction stays open:**

- Tables and indexes keep growing, because nothing can be cleaned up. After 15 minutes `delivery` took about 530 MB, against about 192 MB without the open transaction. Cleanup afterwards makes the space reusable but mostly does not return it to the operating system.
- Retries and replays are read from the start of their queues, so claims slow down with the number of retries and replays since the transaction began.
- Checkpoints read from the oldest pending new delivery. A failing entity holds that back, so checkpoint cost grows.
- Dashboard queries count whole tables.

The benchmark has no failures or replays while the transaction is open, so the cost of the two middle items was not measured there. Nothing longer than 15 minutes was run.

Upgrading an existing database: stop every instance first. Migration `V5__flat_claims.sql` changes the sequence counter's key, which older code cannot write to.

After restoring a backup, or failing over to a copy of the database, restart every instance, so that no relay or dispatcher keeps a position from the old one.

## Requirements

Java 25, Maven, Node 24. Everything was run on Linux x86_64 only. Tests, benchmarks and the demo use PostgreSQL 18 binaries downloaded as Maven dependencies. Those include x86_64 builds for Linux, Windows and macOS and no ARM builds. Docker is not used.

## Run the tests

```
mvn -B verify
(cd receiver-ts && npm ci && npm run typecheck && npm test)
(cd dashboard && npm ci && npx playwright install chromium && npx playwright test)
node scripts/results-table.mjs --check   # README tables match results/*.json
```

PostgreSQL refuses to run as root. In a root shell on Linux, use `scripts/mvn-local.sh` in place of `mvn`. For the Playwright tests and the scripts in `scripts/`, also set `MVN` to that script and `JAVA_CMD` to `unshare -U --map-user=1000 --map-group=1000 <path to java>`.

## Demo

```
scripts/demo.sh
```

It starts PostgreSQL, the sender, a receiver that acknowledges about 5% of events without processing them and fails about 5% of requests with HTTP 500, and the dashboard at http://127.0.0.1:3000. It uses ports 3000 and 18080. The backend log is `/tmp/hookforge-demo.log`.

The demo API and dashboard listen on 127.0.0.1 only, with the token `demo-token`.

The dashboard shows the sender's view: pending and dead sequence ranges. It cannot show events that a receiver acknowledged and discarded. Those appear only in the receiver's own missing list, and the demo receiver requests them again by itself.

## Benchmarks

Every number below comes from `results/*.json`. The section is generated by `scripts/results-table.mjs`; manual edits are overwritten. Each result file records the commit, hardware and parameters of its run. `scripts/bench.sh all 3` runs them again; it needs a clean git tree and takes a few hours.

How the measurements differ from the plan in SPEC.md, and what they do not show:

- There are no container CPU or memory limits, and no Docker Compose, Testcontainers, Toxiproxy or k6. Docker was not available. The load generator, receivers, dispatcher and PostgreSQL shared one machine and competed for the same CPUs.
- PostgreSQL ran with its default settings. Its data directory was on tmpfs, which is memory, so no commit waited for a disk.
- Nothing was measured over a real network: all requests went over loopback.
- Latency runs from the creation of the delivery row, at fan-out, to the recorded successful attempt. It does not include the time an event waited in the outbox.
- The ordering test commits all events first and then drains the backlog, so its latencies are queue times.
- In the hung-endpoint test the circuit breaker opens for the hung endpoint, so the result shows the concurrency cap and the breaker together.
- The process-kill test runs one dispatcher process at a time. Two dispatchers sharing a database are covered by tests, not measured.
- Dead tuple counts are PostgreSQL's estimates from `pg_stat_user_tables`.
- The two phases of the open-transaction test ran as separate processes (`JAVA_OPTS=-Dbench.snapshot.phase=control`, then `=open`).

<!-- results:start -->
All result files were measured at commit `569576a60b0651d09ba405b865bb783bc6bed616`.

### Against the SPEC.md criteria

| Test | Outcome | What the runs show |
|---|---|---|
| Kill the dispatcher process 100 times | Met | Events never received: 0. Duplicate rate: 2.37 to 2.86 percent. Kills that left deliveries in flight: 100 of 100. |
| Crash between commit and relay | Met | Killed per run: 30 application processes after they committed, 30 relay processes mid-work. Deliveries never received: 0 of 60000. Endpoints with a sequence gap or repeat: 0. |
| Drop the final N events | Met | For N = 1, 10 and 100: one checkpoint reported every discarded event in 9 of 9 cases, with 0 false positives. |
| Receiver returns 200 and discards 1% | Met | Discards detected: 53 of 53, 54 of 54, 51 of 51. Detection p95: 934.9 to 987.14 ms with a 1 s checkpoint interval. |
| Transactions commit out of order | Met | A reader polling by `id > last_seen` lost 5306 to 5309 of 8000 events. The relay lost 0. |
| One of 200 endpoints hangs | Met | Healthy p99 with the hung endpoint divided by baseline p99: 0.94 to 0.96 (limit 2). |
| Unordered, entity FIFO, endpoint FIFO | Measured | Median deliveries per second: unordered 3538.87, entity FIFO 3602.37, endpoint FIFO 644.98. Median p99 (queue time while draining a backlog): 5504.43, 5425.25 and 30010.6 ms. |
| Open REPEATABLE READ transaction under load | Measured | Control, then with the transaction open. `delivery` dead tuples: 45 to 59974, then 900608 to 901357. `delivery` size in bytes: 190390272 to 192462848, then 529997824 to 531226624. Claim round p99: 11.72 to 11.96 ms, then 13.52 to 15.24 ms. Delivery p99, counting finished deliveries only: 25.22 to 25.73 ms, then 26.94 to 28.67 ms. Deliveries finished: 450010 to 450020, then 450010. Fanned out but not delivered at the end: 0, then 0. Events never fanned out: 0, then 0. |
| Replay 10,000 during live traffic | Met | Stale overwrites: 0. Live p99 change during replay: -0.49 to 0.06 ms. All 10000 replays delivered after 19.24 to 19.25 s. |

### All measurements

#### Kill the dispatcher process 100 times

Source: `results/process-kill-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317640 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: events = 10000; kills = 100; kill_signal = SIGKILL (Process.destroyForcibly); receiver_delay_ms = 20; lease_seconds = 3; kill_timing = 0 to 100 ms after the new process has claimed deliveries

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| processes_killed | 100 | 100 | 100 | 100 | 100 to 100 |
| kills_that_left_deliveries_in_flight | 100 | 100 | 100 | 100 | 100 to 100 |
| deliveries_done_when_kills_ended | 0 | 0 | 0 | 0 | 0 to 0 |
| deliveries_done_at_end | 10000 | 10000 | 10000 | 10000 | 10000 to 10000 |
| events_never_received | 0 | 0 | 0 | 0 | 0 to 0 |
| requests_received | 10237 | 10286 | 10254 | 10254 | 10237 to 10286 |
| unique_events_received | 10000 | 10000 | 10000 | 10000 | 10000 to 10000 |
| duplicate_requests | 237 | 286 | 254 | 254 | 237 to 286 |
| duplicate_rate_percent | 2.37 | 2.86 | 2.54 | 2.54 | 2.37 to 2.86 |

#### Crash between commit and relay

Source: `results/commit-relay-crash-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317640 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: rounds = 30; events_committed_per_round = 500; endpoints = 4; relay_batch = 5; kill_signal = SIGKILL (Process.destroyForcibly); relay_killed_after_ms = 0 to 400 after it is ready

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| events_committed | 15000 | 15000 | 15000 | 15000 | 15000 to 15000 |
| publisher_processes_killed | 30 | 30 | 30 | 30 | 30 to 30 |
| rounds_where_all_new_events_were_unrelayed_after_the_commit_crash | 30 | 30 | 30 | 30 | 30 to 30 |
| relay_processes_killed | 30 | 30 | 30 | 30 | 30 to 30 |
| relay_kills_with_outbox_rows_left | 30 | 30 | 30 | 30 | 30 to 30 |
| deliveries_expected | 60000 | 60000 | 60000 | 60000 | 60000 to 60000 |
| delivery_rows | 60000 | 60000 | 60000 | 60000 | 60000 to 60000 |
| deliveries_never_received | 0 | 0 | 0 | 0 | 0 to 0 |
| endpoints_with_a_sequence_gap_or_repeat | 0 | 0 | 0 | 0 | 0 to 0 |

#### Drop the final N events

Source: `results/drop-final-n-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317640 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: events_per_case = 1000; final_events_discarded = 1, 10 and 100; events_published_after_the_discarded_ones = 0

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| final_1.events_published | 1000 | 1000 | 1000 | 1000 | 1000 to 1000 |
| final_1.events_discarded | 1 | 1 | 1 | 1 | 1 to 1 |
| final_1.applied_before_checkpoint | 999 | 999 | 999 | 999 | 999 to 999 |
| final_1.missing_reported_before_checkpoint | 0 | 0 | 0 | 0 | 0 to 0 |
| final_1.checkpoint_send_and_compute_ms | 9.77 | 9.2 | 9.93 | 9.77 | 9.2 to 9.93 |
| final_1.discarded_events_reported_missing_after_one_checkpoint | 1 | 1 | 1 | 1 | 1 to 1 |
| final_1.false_positives | 0 | 0 | 0 | 0 | 0 to 0 |
| final_1.applied_after_repair | 1000 | 1000 | 1000 | 1000 | 1000 to 1000 |
| final_1.missing_after_repair | 0 | 0 | 0 | 0 | 0 to 0 |
| final_10.events_published | 1000 | 1000 | 1000 | 1000 | 1000 to 1000 |
| final_10.events_discarded | 10 | 10 | 10 | 10 | 10 to 10 |
| final_10.applied_before_checkpoint | 990 | 990 | 990 | 990 | 990 to 990 |
| final_10.missing_reported_before_checkpoint | 0 | 0 | 0 | 0 | 0 to 0 |
| final_10.checkpoint_send_and_compute_ms | 4.84 | 5.75 | 4.78 | 4.84 | 4.78 to 5.75 |
| final_10.discarded_events_reported_missing_after_one_checkpoint | 10 | 10 | 10 | 10 | 10 to 10 |
| final_10.false_positives | 0 | 0 | 0 | 0 | 0 to 0 |
| final_10.applied_after_repair | 1000 | 1000 | 1000 | 1000 | 1000 to 1000 |
| final_10.missing_after_repair | 0 | 0 | 0 | 0 | 0 to 0 |
| final_100.events_published | 1000 | 1000 | 1000 | 1000 | 1000 to 1000 |
| final_100.events_discarded | 100 | 100 | 100 | 100 | 100 to 100 |
| final_100.applied_before_checkpoint | 900 | 900 | 900 | 900 | 900 to 900 |
| final_100.missing_reported_before_checkpoint | 0 | 0 | 0 | 0 | 0 to 0 |
| final_100.checkpoint_send_and_compute_ms | 6.32 | 4.73 | 5.06 | 5.06 | 4.73 to 6.32 |
| final_100.discarded_events_reported_missing_after_one_checkpoint | 100 | 100 | 100 | 100 | 100 to 100 |
| final_100.false_positives | 0 | 0 | 0 | 0 | 0 to 0 |
| final_100.applied_after_repair | 1000 | 1000 | 1000 | 1000 | 1000 to 1000 |
| final_100.missing_after_repair | 0 | 0 | 0 | 0 | 0 to 0 |

#### Receiver returns 200 and discards 1%

Source: `results/detection-time-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317640 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: publish_rate_per_second = 200; publish_seconds = 25; discard_percent = 1; checkpoint_interval_seconds = 1; repair_interval_seconds = 1; detection_time_definition = from the moment the receiver discards an event to the moment the receiver has stored the next checkpoint and computed it as missing

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| events_published | 5001 | 5001 | 5002 | 5001 | 5001 to 5002 |
| events_discarded_silently | 53 | 54 | 51 | 53 | 51 to 54 |
| discards_detected | 53 | 54 | 51 | 53 | 51 to 54 |
| events_applied_at_end | 5001 | 5001 | 5002 | 5001 | 5001 to 5002 |
| all_repaired | true | true | true |  |  |
| detection_p50_ms | 649.55 | 491.23 | 487.74 | 491.23 | 487.74 to 649.55 |
| detection_p95_ms | 969.61 | 987.14 | 934.9 | 969.61 | 934.9 to 987.14 |
| detection_max_ms | 999.12 | 998.38 | 959.45 | 998.38 | 959.45 to 999.12 |
| seconds_from_last_publish_to_all_applied | 1.2 | 1.2 | 1.2 | 1.2 | 1.2 to 1.2 |

#### Transactions commit out of order

Source: `results/out-of-order-commit-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317640 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: writer_threads = 16; events_per_writer = 500; random_delay_before_commit_ms = 0 to 20

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| events_committed | 8000 | 8000 | 8000 | 8000 | 8000 to 8000 |
| cursor_reader_saw | 2694 | 2691 | 2692 | 2692 | 2691 to 2694 |
| cursor_reader_lost | 5306 | 5309 | 5308 | 5308 | 5306 to 5309 |
| relay_saw | 8000 | 8000 | 8000 | 8000 | 8000 to 8000 |
| relay_lost | 0 | 0 | 0 | 0 | 0 to 0 |

#### One of 200 endpoints hangs

Source: `results/hung-endpoint-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317640 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: endpoints = 200; events_per_second = 300; seconds = 30; share_of_traffic_to_hung_endpoint_percent = 30; hang_seconds = 30; request_timeout_seconds = 10; circuit_breaker = default settings: opens after 5 consecutive failures; warm_up = 10 seconds of the same load with nothing hanging, discarded

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| baseline.count | 6298 | 6247 | 6341 | 6298 | 6247 to 6341 |
| baseline.p50_ms | 16.18 | 15.96 | 16.25 | 16.18 | 15.96 to 16.25 |
| baseline.p95_ms | 21.26 | 21.39 | 21.21 | 21.26 | 21.21 to 21.39 |
| baseline.p99_ms | 23.68 | 23.63 | 24.29 | 23.68 | 23.63 to 24.29 |
| baseline.max_ms | 138.78 | 100.99 | 135.6 | 135.6 | 100.99 to 138.78 |
| baseline.events_published | 9002 | 9002 | 9002 | 9002 | 9002 to 9002 |
| baseline.healthy_deliveries | 6298 | 6247 | 6341 | 6298 | 6247 to 6341 |
| baseline.healthy_deliveries_done | 6298 | 6247 | 6341 | 6298 | 6247 to 6341 |
| baseline.hung_endpoint_deliveries_done | 2704 | 2755 | 2661 | 2704 | 2661 to 2755 |
| baseline.hung_endpoint_circuit | closed | closed | closed |  |  |
| with_hung_endpoint.count | 6298 | 6247 | 6340 | 6298 | 6247 to 6340 |
| with_hung_endpoint.p50_ms | 15.33 | 15.28 | 15.62 | 15.33 | 15.28 to 15.62 |
| with_hung_endpoint.p95_ms | 20.3 | 20.14 | 20.29 | 20.29 | 20.14 to 20.3 |
| with_hung_endpoint.p99_ms | 22.75 | 22.66 | 22.79 | 22.75 | 22.66 to 22.79 |
| with_hung_endpoint.max_ms | 106.45 | 99.39 | 103.45 | 103.45 | 99.39 to 106.45 |
| with_hung_endpoint.events_published | 9002 | 9002 | 9001 | 9002 | 9001 to 9002 |
| with_hung_endpoint.healthy_deliveries | 6298 | 6247 | 6340 | 6298 | 6247 to 6340 |
| with_hung_endpoint.healthy_deliveries_done | 6298 | 6247 | 6340 | 6298 | 6247 to 6340 |
| with_hung_endpoint.hung_endpoint_deliveries_done | 0 | 0 | 0 | 0 | 0 to 0 |
| with_hung_endpoint.hung_endpoint_circuit | open or half-open | open or half-open | open or half-open |  |  |
| healthy_p99_ratio_hung_over_baseline | 0.96 | 0.96 | 0.94 | 0.96 | 0.94 to 0.96 |

#### Unordered, entity FIFO, endpoint FIFO

Source: `results/ordering-modes-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317640 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: endpoints = 4; events = 5000; deliveries = 20000; entities = 500; receiver_delay_ms = 2; max_concurrency_per_endpoint = 8; method = all events are committed and fanned out first, then the dispatcher drains the backlog; latency is time from drain start to a successful attempt; warm_up = one unordered pass, discarded

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| none.deliveries_done | 20000 | 20000 | 20000 | 20000 | 20000 to 20000 |
| none.seconds | 5.82 | 5.61 | 5.65 | 5.65 | 5.61 to 5.82 |
| none.deliveries_per_second | 3436.71 | 3562.26 | 3538.87 | 3538.87 | 3436.71 to 3562.26 |
| none.p99_ms | 5652.7 | 5468.95 | 5504.43 | 5504.43 | 5468.95 to 5652.7 |
| none.p50_ms | 2961.67 | 2849.41 | 2868.87 | 2868.87 | 2849.41 to 2961.67 |
| entity.deliveries_done | 20000 | 20000 | 20000 | 20000 | 20000 to 20000 |
| entity.seconds | 5.6 | 5.55 | 5.48 | 5.55 | 5.48 to 5.6 |
| entity.deliveries_per_second | 3569.85 | 3602.37 | 3649.11 | 3602.37 | 3569.85 to 3649.11 |
| entity.p99_ms | 5430.75 | 5425.25 | 5303.06 | 5425.25 | 5303.06 to 5430.75 |
| entity.p50_ms | 2773.54 | 2735.26 | 2671.53 | 2735.26 | 2671.53 to 2773.54 |
| endpoint.deliveries_done | 20000 | 20000 | 20000 | 20000 | 20000 to 20000 |
| endpoint.seconds | 31.05 | 31.01 | 30.95 | 31.01 | 30.95 to 31.05 |
| endpoint.deliveries_per_second | 644.08 | 644.98 | 646.26 | 644.98 | 644.08 to 646.26 |
| endpoint.p99_ms | 30010.6 | 30025.19 | 29890.71 | 30010.6 | 29890.71 to 30025.19 |
| endpoint.p50_ms | 14518.41 | 14530.22 | 14552.21 | 14530.22 | 14518.41 to 14552.21 |

#### Open REPEATABLE READ transaction under load

Source: `results/long-snapshot-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317640 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: seconds_per_phase = 900; endpoints = 10; events_per_second = 50; deliveries_per_second = 500

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| control.claim_round_p50_ms | 5.75 | 5.92 | 5.81 | 5.81 | 5.75 to 5.92 |
| control.claim_round_p99_ms | 11.83 | 11.96 | 11.72 | 11.83 | 11.72 to 11.96 |
| control.claim_rounds | 106246 | 104460 | 105664 | 105664 | 104460 to 106246 |
| control.delivery_latency.count | 450020 | 450020 | 450010 | 450020 | 450010 to 450020 |
| control.delivery_latency.p50_ms | 17.46 | 17.62 | 17.52 | 17.52 | 17.46 to 17.62 |
| control.delivery_latency.p95_ms | 22.95 | 23.16 | 22.84 | 22.95 | 22.84 to 23.16 |
| control.delivery_latency.p99_ms | 25.49 | 25.73 | 25.22 | 25.49 | 25.22 to 25.73 |
| control.delivery_latency.max_ms | 303.38 | 301.7 | 336.4 | 303.38 | 301.7 to 336.4 |
| control.deliveries_not_done_at_end | 0 | 0 | 0 | 0 | 0 to 0 |
| control.events_not_relayed_at_end | 0 | 0 | 0 | 0 | 0 to 0 |
| control.table_delivery.dead_tuples | 45 | 59963 | 59974 | 59963 | 45 to 59974 |
| control.table_delivery.live_tuples | 450020 | 450018 | 450009 | 450018 | 450009 to 450020 |
| control.table_delivery.total_size_bytes | 192462848 | 190652416 | 190390272 | 190652416 | 190390272 to 192462848 |
| control.table_delivery.autovacuum_runs | 13 | 12 | 12 | 12 | 12 to 13 |
| control.table_outbox.dead_tuples | 475 | 451 | 405 | 451 | 405 to 475 |
| control.table_outbox.live_tuples | 45025 | 45003 | 45004 | 45004 | 45003 to 45025 |
| control.table_outbox.total_size_bytes | 9437184 | 9412608 | 9396224 | 9412608 | 9396224 to 9437184 |
| control.table_outbox.autovacuum_runs | 8 | 8 | 8 | 8 | 8 to 8 |
| control.table_attempt_default.dead_tuples | 0 | 0 | 0 | 0 | 0 to 0 |
| control.table_attempt_default.live_tuples | 448949 | 449290 | 448934 | 448949 | 448934 to 449290 |
| control.table_attempt_default.total_size_bytes | 45154304 | 45096960 | 45137920 | 45137920 | 45096960 to 45154304 |
| control.table_attempt_default.autovacuum_runs | 9 | 9 | 9 | 9 | 9 to 9 |
| control.table_endpoint.dead_tuples | 0 | 0 | 0 | 0 | 0 to 0 |
| control.table_endpoint.live_tuples | 10 | 10 | 10 | 10 | 10 to 10 |
| control.table_endpoint.total_size_bytes | 32768 | 32768 | 32768 | 32768 | 32768 to 32768 |
| control.table_endpoint.autovacuum_runs | 0 | 0 | 0 | 0 | 0 to 0 |
| control.table_sequence_counter.dead_tuples | 0 | 0 | 10 | 0 | 0 to 10 |
| control.table_sequence_counter.live_tuples | 10 | 10 | 10 | 10 | 10 to 10 |
| control.table_sequence_counter.total_size_bytes | 3203072 | 3129344 | 3096576 | 3129344 | 3096576 to 3203072 |
| control.table_sequence_counter.autovacuum_runs | 15 | 15 | 15 | 15 | 15 to 15 |
| with_open_repeatable_read_transaction.claim_round_p50_ms | 7.08 | 7.13 | 6.96 | 7.08 | 6.96 to 7.13 |
| with_open_repeatable_read_transaction.claim_round_p99_ms | 15.24 | 13.52 | 13.93 | 13.93 | 13.52 to 15.24 |
| with_open_repeatable_read_transaction.claim_rounds | 92608 | 95108 | 95382 | 95108 | 92608 to 95382 |
| with_open_repeatable_read_transaction.delivery_latency.count | 450010 | 450010 | 450010 | 450010 | 450010 to 450010 |
| with_open_repeatable_read_transaction.delivery_latency.p50_ms | 18.96 | 18.59 | 18.62 | 18.62 | 18.59 to 18.96 |
| with_open_repeatable_read_transaction.delivery_latency.p95_ms | 25.68 | 24.3 | 24.49 | 24.49 | 24.3 to 25.68 |
| with_open_repeatable_read_transaction.delivery_latency.p99_ms | 28.67 | 27.08 | 26.94 | 27.08 | 26.94 to 28.67 |
| with_open_repeatable_read_transaction.delivery_latency.max_ms | 304.81 | 346.07 | 294.08 | 304.81 | 294.08 to 346.07 |
| with_open_repeatable_read_transaction.deliveries_not_done_at_end | 0 | 0 | 0 | 0 | 0 to 0 |
| with_open_repeatable_read_transaction.events_not_relayed_at_end | 0 | 0 | 0 | 0 | 0 to 0 |
| with_open_repeatable_read_transaction.table_delivery.dead_tuples | 900608 | 900639 | 901357 | 900639 | 900608 to 901357 |
| with_open_repeatable_read_transaction.table_delivery.live_tuples | 449443 | 449244 | 448773 | 449244 | 448773 to 449443 |
| with_open_repeatable_read_transaction.table_delivery.total_size_bytes | 529997824 | 531226624 | 530644992 | 530644992 | 529997824 to 531226624 |
| with_open_repeatable_read_transaction.table_delivery.autovacuum_runs | 15 | 15 | 15 | 15 | 15 to 15 |
| with_open_repeatable_read_transaction.table_outbox.dead_tuples | 45028 | 45002 | 45043 | 45028 | 45002 to 45043 |
| with_open_repeatable_read_transaction.table_outbox.live_tuples | 44999 | 45000 | 45042 | 45000 | 44999 to 45042 |
| with_open_repeatable_read_transaction.table_outbox.total_size_bytes | 13754368 | 13811712 | 13778944 | 13778944 | 13754368 to 13811712 |
| with_open_repeatable_read_transaction.table_outbox.autovacuum_runs | 15 | 15 | 15 | 15 | 15 to 15 |
| with_open_repeatable_read_transaction.table_attempt_default.dead_tuples | 0 | 0 | 0 | 0 | 0 to 0 |
| with_open_repeatable_read_transaction.table_attempt_default.live_tuples | 450010 | 450010 | 450010 | 450010 | 450010 to 450010 |
| with_open_repeatable_read_transaction.table_attempt_default.total_size_bytes | 45031424 | 45121536 | 45088768 | 45088768 | 45031424 to 45121536 |
| with_open_repeatable_read_transaction.table_attempt_default.autovacuum_runs | 9 | 9 | 9 | 9 | 9 to 9 |
| with_open_repeatable_read_transaction.table_endpoint.dead_tuples | 0 | 0 | 0 | 0 | 0 to 0 |
| with_open_repeatable_read_transaction.table_endpoint.live_tuples | 0 | 0 | 0 | 0 | 0 to 0 |
| with_open_repeatable_read_transaction.table_endpoint.total_size_bytes | 32768 | 32768 | 32768 | 32768 | 32768 to 32768 |
| with_open_repeatable_read_transaction.table_endpoint.autovacuum_runs | 0 | 0 | 0 | 0 | 0 to 0 |
| with_open_repeatable_read_transaction.table_sequence_counter.dead_tuples | 350290 | 350440 | 349980 | 350290 | 349980 to 350440 |
| with_open_repeatable_read_transaction.table_sequence_counter.live_tuples | 10 | 10 | 10 | 10 | 10 to 10 |
| with_open_repeatable_read_transaction.table_sequence_counter.total_size_bytes | 42770432 | 42778624 | 42704896 | 42770432 | 42704896 to 42778624 |
| with_open_repeatable_read_transaction.table_sequence_counter.autovacuum_runs | 15 | 15 | 15 | 15 | 15 to 15 |

#### Replay 10,000 during live traffic

Source: `results/replay-live-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317640 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: seeded_events = 10000; entities = 500; live_events_per_second = 100; baseline_seconds = 30; seconds_with_replay_running = 40; replay_rate_limit_per_second = 500; seed_phase_discard_percent = 10

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| replay_queued | 10000 | 10000 | 10000 | 10000 | 10000 to 10000 |
| live_without_replay.count | 3000 | 2999 | 2999 | 2999 | 2999 to 3000 |
| live_without_replay.p50_ms | 8.05 | 7.81 | 7.94 | 7.94 | 7.81 to 8.05 |
| live_without_replay.p95_ms | 11.44 | 11.44 | 11.43 | 11.44 | 11.43 to 11.44 |
| live_without_replay.p99_ms | 12.94 | 13.18 | 13.26 | 13.18 | 12.94 to 13.26 |
| live_without_replay.max_ms | 18.56 | 19.17 | 15.37 | 18.56 | 15.37 to 19.17 |
| live_during_replay.count | 3998 | 4001 | 4000 | 4000 | 3998 to 4001 |
| live_during_replay.p50_ms | 7.16 | 7.21 | 7.22 | 7.21 | 7.16 to 7.22 |
| live_during_replay.p95_ms | 11.08 | 11.28 | 11.19 | 11.19 | 11.08 to 11.28 |
| live_during_replay.p99_ms | 13 | 12.69 | 13.12 | 13 | 12.69 to 13.12 |
| live_during_replay.max_ms | 19.4 | 18.01 | 17.08 | 18.01 | 17.08 to 19.4 |
| live_p99_change_ms | 0.06 | -0.49 | -0.14 | -0.14 | -0.49 to 0.06 |
| seconds_until_all_replays_delivered | 19.24 | 19.25 | 19.25 | 19.25 | 19.24 to 19.25 |
| receiver_outcomes_after_seed.STALE | 1025 | 1008 | 1005 | 1008 | 1005 to 1025 |
| receiver_outcomes_after_seed.DUPLICATE | 8975 | 8992 | 8995 | 8992 | 8975 to 8995 |
| receiver_outcomes_after_seed.PROCESSED | 7002 | 7003 | 7003 | 7003 | 7002 to 7003 |
| stale_overwrites | 0 | 0 | 0 | 0 | 0 to 0 |
| entities_whose_final_version_differs_from_newest_published | 0 | 0 | 0 | 0 | 0 to 0 |

<!-- results:end -->

## Limits

**Security**

- The dashboard has no login and does not check where a request comes from. Anyone who can reach it can replay deliveries, and so can a web page open in that person's browser. It needs authentication and cross-site request protection in front of it.
- The API speaks plain HTTP and listens on all interfaces.
- Endpoint URLs are not validated. Register only URLs you trust, because the sender will call internal addresses too.
- Signing secrets are stored in the database in plain text.

**Operation**

- Nothing schedules `Retention.purge`, so finished rows accumulate until you call it.
- Nothing schedules the reconciler. It is a class exercised by tests against the fake provider, whose webhooks are an in-process callback, not HTTP. It uses one clock for its windows, so provider clock skew larger than the overlap can hide a payment.
- The migrations create tables in your database with plain names, including `endpoint`, `outbox`, `delivery`, `attempt` and `orders`.

**Scale**

- A transaction that stays open for a long time, in any session of the same database, stops PostgreSQL from removing dead rows. See [Long-running transactions](#long-running-transactions).
- Only one relay assigns sequence numbers at a time.
- A claim reads an endpoint's whole retry queue, and reads its replay queue from the start until it has enough to send. In entity FIFO mode up to 100,000 waiting deliveries are remembered in memory per endpoint. Each claim looks up the first waiting delivery of every entity remembered.
- Checkpoints are sent to endpoints one after another, so slow endpoints delay the others.
- `Receiver.missing` checks every sequence number up to the highest assigned on each call.
- The replay rate limit applies per dispatcher instance.

**Receivers**

- The TypeScript package includes only an in-memory store, for tests, and no HTTP client for redelivery requests. You supply both.
