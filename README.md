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

**What went wrong.** An earlier version looked for work from the start of its indexes every time. The dead entry of every delivery finished since the long transaction began was still there, so each lookup read more than the one before. In the 15-minute test the sender finished 70521 to 95308 deliveries, against 450020 without the open transaction (result files at commit `6cfedd6`). Measured with a transaction open:

- The claim, the relay's counter update and the search for endpoints with work each read thousands of pages per call, and the number kept rising.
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

**What still gets worse while a transaction stays open:**

- Tables and indexes keep growing, because nothing can be cleaned up. They shrink only partly afterwards.
- Retries and replays are read from the start of their queues, so claims slow down with the number of retries and replays since the transaction began.
- Checkpoints read from the oldest pending new delivery. A failing entity holds that back, so checkpoint cost grows.
- Dashboard queries count whole tables.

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
All result files were measured at commit `6cfedd6e9318045888502ee16d542b39377146b4`.

### Against the SPEC.md criteria

| Test | Outcome | What the runs show |
|---|---|---|
| Kill the dispatcher process 100 times | Met | Events never received: 0. Duplicate rate: 0.71 to 2.08 percent. Kills that left deliveries in flight: 100 of 100. |
| Crash between commit and relay | Met | Killed per run: 30 application processes after they committed, 30 relay processes mid-work. Deliveries never received: 0 of 60000. Endpoints with a sequence gap or repeat: 0. |
| Drop the final N events | Met | For N = 1, 10 and 100: one checkpoint reported every discarded event in 9 of 9 cases, with 0 false positives. |
| Receiver returns 200 and discards 1% | Met | Discards detected: 53 of 53, 54 of 54, 51 of 51. Detection p95: 947.29 to 982.97 ms with a 1 s checkpoint interval. |
| Transactions commit out of order | Met | A reader polling by `id > last_seen` lost 5185 to 5273 of 8000 events. The relay lost 0. |
| One of 200 endpoints hangs | Met | Healthy p99 with the hung endpoint divided by baseline p99: 1.21 to 1.41 (limit 2). |
| Unordered, entity FIFO, endpoint FIFO | Measured | Median deliveries per second: unordered 2381.18, entity FIFO 1642.25, endpoint FIFO 370.35. Median p99 (queue time while draining a backlog): 8237.64, 12056.32 and 53592.16 ms. |
| Open REPEATABLE READ transaction under load | Measured | Control, then with the transaction open. `delivery` dead tuples: 64188 to 64429, then 141082 to 190696. `delivery` size in bytes: 225550336 to 229097472, then 244015104 to 297623552. Claim round p99: 7.75 to 14.17 ms, then 170.73 to 350.74 ms. Delivery p99, counting finished deliveries only: 19.7 to 93.02 ms, then 540042.51 to 589160.32 ms. Deliveries finished: 450020, then 70521 to 95308. Fanned out but not delivered at the end: 0, then 275779 to 319492. Events never fanned out: 0, then 3522 to 10371. |
| Replay 10,000 during live traffic | Met | Stale overwrites: 0. Live p99 change during replay: 19.3 to 23.99 ms. All 10000 replays delivered after 20.08 to 20.1 s. |

### All measurements

#### Kill the dispatcher process 100 times

Source: `results/process-kill-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317648 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: events = 10000; kills = 100; kill_signal = SIGKILL (Process.destroyForcibly); receiver_delay_ms = 20; lease_seconds = 3; kill_timing = 0 to 100 ms after the new process has claimed deliveries

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| processes_killed | 100 | 100 | 100 | 100 | 100 to 100 |
| kills_that_left_deliveries_in_flight | 100 | 100 | 100 | 100 | 100 to 100 |
| deliveries_done_when_kills_ended | 0 | 0 | 0 | 0 | 0 to 0 |
| deliveries_done_at_end | 10000 | 10000 | 10000 | 10000 | 10000 to 10000 |
| events_never_received | 0 | 0 | 0 | 0 | 0 to 0 |
| requests_received | 10071 | 10208 | 10121 | 10121 | 10071 to 10208 |
| unique_events_received | 10000 | 10000 | 10000 | 10000 | 10000 to 10000 |
| duplicate_requests | 71 | 208 | 121 | 121 | 71 to 208 |
| duplicate_rate_percent | 0.71 | 2.08 | 1.21 | 1.21 | 0.71 to 2.08 |

#### Crash between commit and relay

Source: `results/commit-relay-crash-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317648 kB RAM, PostgreSQL 18.7. Container limits: none.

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

Source: `results/drop-final-n-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317648 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: events_per_case = 1000; final_events_discarded = 1, 10 and 100; events_published_after_the_discarded_ones = 0

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| final_1.events_published | 1000 | 1000 | 1000 | 1000 | 1000 to 1000 |
| final_1.events_discarded | 1 | 1 | 1 | 1 | 1 to 1 |
| final_1.applied_before_checkpoint | 999 | 999 | 999 | 999 | 999 to 999 |
| final_1.missing_reported_before_checkpoint | 0 | 0 | 0 | 0 | 0 to 0 |
| final_1.checkpoint_send_and_compute_ms | 11.48 | 13.79 | 10.48 | 11.48 | 10.48 to 13.79 |
| final_1.discarded_events_reported_missing_after_one_checkpoint | 1 | 1 | 1 | 1 | 1 to 1 |
| final_1.false_positives | 0 | 0 | 0 | 0 | 0 to 0 |
| final_1.applied_after_repair | 1000 | 1000 | 1000 | 1000 | 1000 to 1000 |
| final_1.missing_after_repair | 0 | 0 | 0 | 0 | 0 to 0 |
| final_10.events_published | 1000 | 1000 | 1000 | 1000 | 1000 to 1000 |
| final_10.events_discarded | 10 | 10 | 10 | 10 | 10 to 10 |
| final_10.applied_before_checkpoint | 990 | 990 | 990 | 990 | 990 to 990 |
| final_10.missing_reported_before_checkpoint | 0 | 0 | 0 | 0 | 0 to 0 |
| final_10.checkpoint_send_and_compute_ms | 7.1 | 5.81 | 6.61 | 6.61 | 5.81 to 7.1 |
| final_10.discarded_events_reported_missing_after_one_checkpoint | 10 | 10 | 10 | 10 | 10 to 10 |
| final_10.false_positives | 0 | 0 | 0 | 0 | 0 to 0 |
| final_10.applied_after_repair | 1000 | 1000 | 1000 | 1000 | 1000 to 1000 |
| final_10.missing_after_repair | 0 | 0 | 0 | 0 | 0 to 0 |
| final_100.events_published | 1000 | 1000 | 1000 | 1000 | 1000 to 1000 |
| final_100.events_discarded | 100 | 100 | 100 | 100 | 100 to 100 |
| final_100.applied_before_checkpoint | 900 | 900 | 900 | 900 | 900 to 900 |
| final_100.missing_reported_before_checkpoint | 0 | 0 | 0 | 0 | 0 to 0 |
| final_100.checkpoint_send_and_compute_ms | 6.86 | 6.2 | 6.69 | 6.69 | 6.2 to 6.86 |
| final_100.discarded_events_reported_missing_after_one_checkpoint | 100 | 100 | 100 | 100 | 100 to 100 |
| final_100.false_positives | 0 | 0 | 0 | 0 | 0 to 0 |
| final_100.applied_after_repair | 1000 | 1000 | 1000 | 1000 | 1000 to 1000 |
| final_100.missing_after_repair | 0 | 0 | 0 | 0 | 0 to 0 |

#### Receiver returns 200 and discards 1%

Source: `results/detection-time-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317648 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: publish_rate_per_second = 200; publish_seconds = 25; discard_percent = 1; checkpoint_interval_seconds = 1; repair_interval_seconds = 1; detection_time_definition = from the moment the receiver discards an event to the moment the receiver has stored the next checkpoint and computed it as missing

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| events_published | 5002 | 5001 | 5002 | 5002 | 5001 to 5002 |
| events_discarded_silently | 53 | 54 | 51 | 53 | 51 to 54 |
| discards_detected | 53 | 54 | 51 | 53 | 51 to 54 |
| events_applied_at_end | 5002 | 5001 | 5002 | 5002 | 5001 to 5002 |
| all_repaired | true | true | true |  |  |
| detection_p50_ms | 604.75 | 488 | 563.05 | 563.05 | 488 to 604.75 |
| detection_p95_ms | 974 | 982.97 | 947.29 | 974 | 947.29 to 982.97 |
| detection_max_ms | 1003.34 | 1002.46 | 1003.52 | 1003.34 | 1002.46 to 1003.52 |
| seconds_from_last_publish_to_all_applied | 1.2 | 0.2 | 1.2 | 1.2 | 0.2 to 1.2 |

#### Transactions commit out of order

Source: `results/out-of-order-commit-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317648 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: writer_threads = 16; events_per_writer = 500; random_delay_before_commit_ms = 0 to 20

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| events_committed | 8000 | 8000 | 8000 | 8000 | 8000 to 8000 |
| cursor_reader_saw | 2741 | 2727 | 2815 | 2741 | 2727 to 2815 |
| cursor_reader_lost | 5259 | 5273 | 5185 | 5259 | 5185 to 5273 |
| relay_saw | 8000 | 8000 | 8000 | 8000 | 8000 to 8000 |
| relay_lost | 0 | 0 | 0 | 0 | 0 to 0 |

#### One of 200 endpoints hangs

Source: `results/hung-endpoint-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317648 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: endpoints = 200; events_per_second = 300; seconds = 30; share_of_traffic_to_hung_endpoint_percent = 30; hang_seconds = 30; request_timeout_seconds = 10; circuit_breaker = default settings: opens after 5 consecutive failures; warm_up = 10 seconds of the same load with nothing hanging, discarded

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| baseline.count | 6297 | 6247 | 6341 | 6297 | 6247 to 6341 |
| baseline.p50_ms | 11.26 | 11.32 | 10.93 | 11.26 | 10.93 to 11.32 |
| baseline.p95_ms | 15.17 | 15.03 | 15.12 | 15.12 | 15.03 to 15.17 |
| baseline.p99_ms | 16.73 | 16.65 | 17.57 | 16.73 | 16.65 to 17.57 |
| baseline.max_ms | 22.85 | 23.44 | 28.79 | 23.44 | 22.85 to 28.79 |
| baseline.events_published | 9001 | 9001 | 9002 | 9001 | 9001 to 9002 |
| baseline.healthy_deliveries | 6297 | 6247 | 6341 | 6297 | 6247 to 6341 |
| baseline.healthy_deliveries_done | 6297 | 6247 | 6341 | 6297 | 6247 to 6341 |
| baseline.hung_endpoint_deliveries_done | 2704 | 2754 | 2661 | 2704 | 2661 to 2754 |
| baseline.hung_endpoint_circuit | closed | closed | closed |  |  |
| with_hung_endpoint.count | 6298 | 6247 | 6340 | 6298 | 6247 to 6340 |
| with_hung_endpoint.p50_ms | 13.29 | 12.58 | 12.73 | 12.73 | 12.58 to 13.29 |
| with_hung_endpoint.p95_ms | 19.53 | 17.89 | 19.82 | 19.53 | 17.89 to 19.82 |
| with_hung_endpoint.p99_ms | 23.63 | 20.09 | 23.23 | 23.23 | 20.09 to 23.63 |
| with_hung_endpoint.max_ms | 34.85 | 23.55 | 30.08 | 30.08 | 23.55 to 34.85 |
| with_hung_endpoint.events_published | 9002 | 9001 | 9001 | 9001 | 9001 to 9002 |
| with_hung_endpoint.healthy_deliveries | 6298 | 6247 | 6340 | 6298 | 6247 to 6340 |
| with_hung_endpoint.healthy_deliveries_done | 6298 | 6247 | 6340 | 6298 | 6247 to 6340 |
| with_hung_endpoint.hung_endpoint_deliveries_done | 0 | 0 | 0 | 0 | 0 to 0 |
| with_hung_endpoint.hung_endpoint_circuit | open or half-open | open or half-open | open or half-open |  |  |
| healthy_p99_ratio_hung_over_baseline | 1.41 | 1.21 | 1.32 | 1.32 | 1.21 to 1.41 |

#### Unordered, entity FIFO, endpoint FIFO

Source: `results/ordering-modes-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317648 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: endpoints = 4; events = 5000; deliveries = 20000; entities = 500; receiver_delay_ms = 2; max_concurrency_per_endpoint = 8; method = all events are committed and fanned out first, then the dispatcher drains the backlog; latency is time from drain start to a successful attempt; warm_up = one unordered pass, discarded

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| none.deliveries_done | 20000 | 20000 | 20000 | 20000 | 20000 to 20000 |
| none.seconds | 8.09 | 8.56 | 8.4 | 8.4 | 8.09 to 8.56 |
| none.deliveries_per_second | 2473.1 | 2337.18 | 2381.18 | 2381.18 | 2337.18 to 2473.1 |
| none.p99_ms | 7911.98 | 8392.52 | 8237.64 | 8237.64 | 7911.98 to 8392.52 |
| none.p50_ms | 4758.24 | 5033.39 | 4878.81 | 4878.81 | 4758.24 to 5033.39 |
| entity.deliveries_done | 20000 | 20000 | 20000 | 20000 | 20000 to 20000 |
| entity.seconds | 11.79 | 12.54 | 12.18 | 12.18 | 11.79 to 12.54 |
| entity.deliveries_per_second | 1696.14 | 1594.56 | 1642.25 | 1642.25 | 1594.56 to 1696.14 |
| entity.p99_ms | 11671.63 | 12368.19 | 12056.32 | 12056.32 | 11671.63 to 12368.19 |
| entity.p50_ms | 7292.9 | 7750.68 | 7527.06 | 7527.06 | 7292.9 to 7750.68 |
| endpoint.deliveries_done | 20000 | 20000 | 20000 | 20000 | 20000 to 20000 |
| endpoint.seconds | 54 | 54.12 | 53.78 | 54 | 53.78 to 54.12 |
| endpoint.deliveries_per_second | 370.35 | 369.58 | 371.89 | 370.35 | 369.58 to 371.89 |
| endpoint.p99_ms | 53592.16 | 53680.83 | 53474.37 | 53592.16 | 53474.37 to 53680.83 |
| endpoint.p50_ms | 35913.56 | 35594.48 | 35198.88 | 35594.48 | 35198.88 to 35913.56 |

#### Open REPEATABLE READ transaction under load

Source: `results/long-snapshot-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317648 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: seconds_per_phase = 900; endpoints = 10; events_per_second = 50; deliveries_per_second = 500

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| control.claim_round_p50_ms | 0.19 | 0.2 | 0.23 | 0.2 | 0.19 to 0.23 |
| control.claim_round_p99_ms | 7.75 | 8.25 | 14.17 | 8.25 | 7.75 to 14.17 |
| control.claim_rounds | 168509 | 166775 | 155078 | 166775 | 155078 to 168509 |
| control.delivery_latency.count | 450020 | 450020 | 450020 | 450020 | 450020 to 450020 |
| control.delivery_latency.p50_ms | 12.45 | 12.85 | 14.63 | 12.85 | 12.45 to 14.63 |
| control.delivery_latency.p95_ms | 17.61 | 18.59 | 44.92 | 18.59 | 17.61 to 44.92 |
| control.delivery_latency.p99_ms | 19.7 | 22.64 | 93.02 | 22.64 | 19.7 to 93.02 |
| control.delivery_latency.max_ms | 299.76 | 303.12 | 340.67 | 303.12 | 299.76 to 340.67 |
| control.deliveries_not_done_at_end | 0 | 0 | 0 | 0 | 0 to 0 |
| control.events_not_relayed_at_end | 0 | 0 | 0 | 0 | 0 to 0 |
| control.table_delivery.dead_tuples | 64371 | 64188 | 64429 | 64371 | 64188 to 64429 |
| control.table_delivery.live_tuples | 450070 | 450170 | 450020 | 450070 | 450020 to 450170 |
| control.table_delivery.total_size_bytes | 229097472 | 226009088 | 225550336 | 226009088 | 225550336 to 229097472 |
| control.table_delivery.autovacuum_runs | 9 | 9 | 9 | 9 | 9 to 9 |
| control.table_outbox.dead_tuples | 9 | 20 | 30 | 20 | 9 to 30 |
| control.table_outbox.live_tuples | 45043 | 45051 | 45024 | 45043 | 45024 to 45051 |
| control.table_outbox.total_size_bytes | 9502720 | 9216000 | 9404416 | 9404416 | 9216000 to 9502720 |
| control.table_outbox.autovacuum_runs | 9 | 9 | 9 | 9 | 9 to 9 |
| control.table_attempt_default.dead_tuples | 0 | 0 | 0 | 0 | 0 to 0 |
| control.table_attempt_default.live_tuples | 449172 | 449742 | 449442 | 449442 | 449172 to 449742 |
| control.table_attempt_default.total_size_bytes | 45170688 | 45228032 | 45113344 | 45170688 | 45113344 to 45228032 |
| control.table_attempt_default.autovacuum_runs | 9 | 9 | 9 | 9 | 9 to 9 |
| control.table_endpoint.dead_tuples | 0 | 0 | 0 | 0 | 0 to 0 |
| control.table_endpoint.live_tuples | 10 | 10 | 10 | 10 | 10 to 10 |
| control.table_endpoint.total_size_bytes | 32768 | 32768 | 32768 | 32768 | 32768 to 32768 |
| control.table_endpoint.autovacuum_runs | 0 | 0 | 0 | 0 | 0 to 0 |
| control.table_sequence_counter.dead_tuples | 130 | 20 | 10 | 20 | 10 to 130 |
| control.table_sequence_counter.live_tuples | 10 | 10 | 10 | 10 | 10 to 10 |
| control.table_sequence_counter.total_size_bytes | 81920 | 81920 | 73728 | 81920 | 73728 to 81920 |
| control.table_sequence_counter.autovacuum_runs | 11 | 9 | 13 | 11 | 9 to 13 |
| with_open_repeatable_read_transaction.claim_round_p50_ms | 47.21 | 51.68 | 44.79 | 47.21 | 44.79 to 51.68 |
| with_open_repeatable_read_transaction.claim_round_p99_ms | 170.73 | 289.27 | 350.74 | 289.27 | 170.73 to 350.74 |
| with_open_repeatable_read_transaction.claim_rounds | 16923 | 14854 | 15167 | 15167 | 14854 to 16923 |
| with_open_repeatable_read_transaction.delivery_latency.count | 71818 | 70521 | 95308 | 71818 | 70521 to 95308 |
| with_open_repeatable_read_transaction.delivery_latency.p50_ms | 200.36 | 309.89 | 244.85 | 244.85 | 200.36 to 309.89 |
| with_open_repeatable_read_transaction.delivery_latency.p95_ms | 105915.24 | 116656.07 | 185056.39 | 116656.07 | 105915.24 to 185056.39 |
| with_open_repeatable_read_transaction.delivery_latency.p99_ms | 578686.22 | 589160.32 | 540042.51 | 578686.22 | 540042.51 to 589160.32 |
| with_open_repeatable_read_transaction.delivery_latency.max_ms | 768844.95 | 830089.59 | 719453.1 | 768844.95 | 719453.1 to 830089.59 |
| with_open_repeatable_read_transaction.deliveries_not_done_at_end | 287742 | 275779 | 319492 | 287742 | 275779 to 319492 |
| with_open_repeatable_read_transaction.events_not_relayed_at_end | 9045 | 10371 | 3522 | 9045 | 3522 to 10371 |
| with_open_repeatable_read_transaction.table_delivery.dead_tuples | 143674 | 141082 | 190696 | 143674 | 141082 to 190696 |
| with_open_repeatable_read_transaction.table_delivery.live_tuples | 359560 | 346300 | 414800 | 359560 | 346300 to 414800 |
| with_open_repeatable_read_transaction.table_delivery.total_size_bytes | 250249216 | 244015104 | 297623552 | 250249216 | 244015104 to 297623552 |
| with_open_repeatable_read_transaction.table_delivery.autovacuum_runs | 15 | 15 | 15 | 15 | 15 to 15 |
| with_open_repeatable_read_transaction.table_outbox.dead_tuples | 35956 | 34630 | 41480 | 35956 | 34630 to 41480 |
| with_open_repeatable_read_transaction.table_outbox.live_tuples | 45063 | 45037 | 45021 | 45037 | 45021 to 45063 |
| with_open_repeatable_read_transaction.table_outbox.total_size_bytes | 13025280 | 13008896 | 13975552 | 13025280 | 13008896 to 13975552 |
| with_open_repeatable_read_transaction.table_outbox.autovacuum_runs | 15 | 15 | 15 | 15 | 15 to 15 |
| with_open_repeatable_read_transaction.table_attempt_default.dead_tuples | 0 | 0 | 0 | 0 | 0 to 0 |
| with_open_repeatable_read_transaction.table_attempt_default.live_tuples | 71853 | 70564 | 95340 | 71853 | 70564 to 95340 |
| with_open_repeatable_read_transaction.table_attempt_default.total_size_bytes | 8912896 | 7192576 | 9691136 | 8912896 | 7192576 to 9691136 |
| with_open_repeatable_read_transaction.table_attempt_default.autovacuum_runs | 2 | 4 | 3 | 3 | 2 to 4 |
| with_open_repeatable_read_transaction.table_endpoint.dead_tuples | 0 | 0 | 0 | 0 | 0 to 0 |
| with_open_repeatable_read_transaction.table_endpoint.live_tuples | 0 | 0 | 0 | 0 | 0 to 0 |
| with_open_repeatable_read_transaction.table_endpoint.total_size_bytes | 32768 | 32768 | 32768 | 32768 | 32768 to 32768 |
| with_open_repeatable_read_transaction.table_endpoint.autovacuum_runs | 0 | 0 | 0 | 0 | 0 to 0 |
| with_open_repeatable_read_transaction.table_sequence_counter.dead_tuples | 359560 | 346300 | 414800 | 359560 | 346300 to 414800 |
| with_open_repeatable_read_transaction.table_sequence_counter.live_tuples | 10 | 10 | 10 | 10 | 10 to 10 |
| with_open_repeatable_read_transaction.table_sequence_counter.total_size_bytes | 18989056 | 18292736 | 21880832 | 18989056 | 18292736 to 21880832 |
| with_open_repeatable_read_transaction.table_sequence_counter.autovacuum_runs | 15 | 15 | 15 | 15 | 15 to 15 |

#### Replay 10,000 during live traffic

Source: `results/replay-live-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317648 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: seeded_events = 10000; entities = 500; live_events_per_second = 100; baseline_seconds = 30; seconds_with_replay_running = 40; replay_rate_limit_per_second = 500; seed_phase_discard_percent = 10

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| replay_queued | 10000 | 10000 | 10000 | 10000 | 10000 to 10000 |
| live_without_replay.count | 3000 | 3000 | 3001 | 3000 | 3000 to 3001 |
| live_without_replay.p50_ms | 8.18 | 7.21 | 8.22 | 8.18 | 7.21 to 8.22 |
| live_without_replay.p95_ms | 11.55 | 10.5 | 11.69 | 11.55 | 10.5 to 11.69 |
| live_without_replay.p99_ms | 13.12 | 12.26 | 13.2 | 13.12 | 12.26 to 13.2 |
| live_without_replay.max_ms | 16.58 | 16.47 | 22.03 | 16.58 | 16.47 to 22.03 |
| live_during_replay.count | 3999 | 4001 | 4001 | 4001 | 3999 to 4001 |
| live_during_replay.p50_ms | 10.27 | 10.29 | 10.52 | 10.29 | 10.27 to 10.52 |
| live_during_replay.p95_ms | 27.78 | 32.47 | 28.87 | 28.87 | 27.78 to 32.47 |
| live_during_replay.p99_ms | 32.42 | 36.25 | 33.83 | 33.83 | 32.42 to 36.25 |
| live_during_replay.max_ms | 41.66 | 42.94 | 49.48 | 42.94 | 41.66 to 49.48 |
| live_p99_change_ms | 19.3 | 23.99 | 20.63 | 20.63 | 19.3 to 23.99 |
| seconds_until_all_replays_delivered | 20.08 | 20.1 | 20.1 | 20.1 | 20.08 to 20.1 |
| receiver_outcomes_after_seed.STALE | 1025 | 1008 | 1005 | 1008 | 1005 to 1025 |
| receiver_outcomes_after_seed.DUPLICATE | 8975 | 8992 | 8995 | 8992 | 8975 to 8995 |
| receiver_outcomes_after_seed.PROCESSED | 7003 | 7003 | 7004 | 7003 | 7003 to 7004 |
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
- A claim reads all of an endpoint's retry and replay queues, and in entity FIFO mode up to 100,000 waiting deliveries are remembered in memory per endpoint.
- Checkpoints are sent to endpoints one after another, so slow endpoints delay the others.
- `Receiver.missing` checks every sequence number up to the highest assigned on each call.
- The replay rate limit applies per dispatcher instance.

**Receivers**

- The TypeScript package includes only an in-memory store, for tests, and no HTTP client for redelivery requests. You supply both.
