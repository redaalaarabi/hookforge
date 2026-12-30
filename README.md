# hookforge

Webhook delivery from a PostgreSQL outbox. A receiver that uses the receiver library can find out which events it never processed, including the last ones sent, and ask for them again. In the default ordering mode, a failing delivery holds back only later events of the same entity. An endpoint whose requests keep failing is also paused as a whole by its circuit breaker.

This is version 0.1.0. It is not published to Maven or npm, and it has not been used in production. [SPEC.md](SPEC.md) describes the problem, the design and the tests it was built against.

## What is here

| Part | Where |
|---|---|
| Outbox, relay (`FOR UPDATE SKIP LOCKED`), dispatcher with leases, retries and dead letters | `server/` |
| [Standard Webhooks](https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md) symmetric signing (HMAC-SHA256), timestamp tolerance, secret rotation | `receiver-java/.../Signing.java`, `receiver-ts/src/signing.ts` |
| Per-endpoint sequence numbers without gaps, from a locked counter row, assigned after subscription filtering | `Relay.java`, `V2__sequences.sql` |
| Checkpoints: highest sequence assigned plus the ranges still pending | `Checkpoints.java` |
| Java receiver: records the sequence in the same transaction as your side effect, computes missing ranges, requests redelivery | `receiver-java/` |
| TypeScript receiver: the same logic behind a storage interface that you implement | `receiver-ts/` |
| Entity FIFO, endpoint FIFO or unordered; concurrency cap; circuit breaker; live, retry and replay queues; replay rate limit | `Dispatcher.java` |
| Monthly partitions for attempt history | `Partitions.java` |
| Order reconciliation against a fake payment provider | `server/.../orders/`, `demo/FakeProvider.java` |
| Dashboard: endpoint health, open sequence ranges, dead letters, replay with preview | `dashboard/` (Next.js) |

`HookforgeApplication` runs the relay, dispatcher, checkpoint sender and HTTP API against your database (`HOOKFORGE_DB_URL`, `HOOKFORGE_DB_USER`, `HOOKFORGE_DB_PASSWORD`, `HOOKFORGE_API_PORT`, `HOOKFORGE_ADMIN_TOKEN`). There is no HTTP API for creating endpoints or publishing events: use `Endpoints.create` and `Outbox.append` from Java, the latter inside your business transaction. No executable jar is packaged.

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
- Order follows outbox ids. If two transactions for one entity commit in the opposite order to their ids, the older version can be skipped or the newer one applied first.

**Finding what is missing**

- Gaps are found only by receivers that use the library, and only up to the last checkpoint received. The application sends checkpoints every 30 seconds by default. Your code decides when to call `repair`.
- A `2xx` response does not mean the receiver processed the event. A receiver that returns 200 and discards it is caught only by the checkpoint comparison.
- Use one receiver database per endpoint. The library's tables are keyed by sequence number and entity, not by endpoint, so two endpoints sharing a database would discard each other's events as duplicates.
- Events cannot be redelivered after retention removes them. A permanently dead endpoint never receives them.
- Writes that bypass the outbox are not captured.

## Requirements

Java 25, Maven, Node 24. Everything was run on Linux x86_64 only. Tests, benchmarks and the demo use PostgreSQL 18 binaries downloaded as Maven dependencies. Those include x86_64 builds for Linux, Windows and macOS and no ARM builds. Docker is not used.

## Run the tests

```
mvn -B verify
(cd receiver-ts && npm ci && npm run typecheck && npm test)
(cd dashboard && npm ci && npx playwright install chromium && npx playwright test)
node scripts/results-table.mjs --check   # README tables match results/*.json
```

PostgreSQL refuses to run as root. In a root shell on Linux, use `scripts/mvn-local.sh` in place of `mvn`. For the Playwright tests and the scripts, also set `MVN` to that script and `JAVA_CMD` to `unshare -U --map-user=1000 --map-group=1000 <path to java>`.

## Demo

```
scripts/demo.sh
```

It starts PostgreSQL, the sender, a receiver that acknowledges about 5% of events without processing them and fails about 5% of requests with HTTP 500, and the dashboard at http://127.0.0.1:3000. It uses ports 3000 and 18080. The backend log is `/tmp/hookforge-demo.log`.

The demo API listens on all network interfaces with the token `demo-token`. Run it only on a machine where that is acceptable.

The dashboard shows the sender's view: pending and dead sequence ranges. It cannot show events that a receiver acknowledged and discarded. Those appear only in the receiver's own missing list, and the demo receiver requests them again by itself.

## Benchmarks

Every number below comes from `results/*.json`. The section is generated by `scripts/results-table.mjs`; manual edits are overwritten. Each result file records the commit, hardware and parameters of its run. `scripts/bench.sh all 3` reproduces them; it needs a clean git tree and takes a few hours.

How the measurements differ from the plan in SPEC.md, and what they do not show:

- There are no container CPU or memory limits, and no Docker Compose, Testcontainers, Toxiproxy or k6. Docker was not available. The load generator, receivers, dispatcher and PostgreSQL shared one machine and competed for the same CPUs.
- PostgreSQL ran with its default settings.
- Nothing was measured over a real network: all requests went over loopback.
- Latency runs from the creation of the delivery row, at fan-out, to the recorded successful attempt. It does not include the time an event waited in the outbox.
- The ordering test commits all events first and then drains the backlog, so its latencies are queue times.
- In the hung-endpoint test the circuit breaker opens for the hung endpoint, so the result shows the concurrency cap and the breaker together.
- The process-kill test runs one dispatcher process at a time. Two dispatchers sharing a database are covered by tests, not measured.
- Dead tuple counts are PostgreSQL's estimates from `pg_stat_user_tables`. The two phases of the open-transaction test ran as separate processes.

<!-- results:start -->
All result files were measured at commit `473fef6fb711c82264f955546414b2727c06fb6a`.

### Against the SPEC.md criteria

| Test | Outcome | What the runs show |
|---|---|---|
| Kill the dispatcher process 100 times | Met | Events never received: 0. Duplicate rate: 2.29 to 2.75 percent. Kills that left deliveries in flight: 37 to 48 of 100. |
| Crash between commit and relay | Met | Deliveries never received: 0 of 60000. Endpoints with a sequence gap or repeat: 0. |
| Drop the final N events | Met | For N = 1, 10 and 100: one checkpoint reported every discarded event in 9 of 9 cases, with 0 false positives. |
| Receiver returns 200 and discards 1% | Met | Discards detected: 53 of 53, 54 of 54, 51 of 51. Detection p95: 935.76 to 970.99 ms with a 1 s checkpoint interval. |
| Transactions commit out of order | Met | A reader polling by `id > last_seen` lost 5252 to 5373 of 8000 events. The relay lost 0. |
| One of 200 endpoints hangs | Met | Healthy p99 with the hung endpoint divided by baseline p99: 1.23 to 1.54 (limit 2). |
| Unordered, entity FIFO, endpoint FIFO | Measured | Median deliveries per second: unordered 2357.47, entity FIFO 1653.82, endpoint FIFO 308.66. Median p99 (queue time while draining a backlog): 8317.61, 11950.75 and 64117.9 ms. |
| Open REPEATABLE READ transaction under load | Not run | No result file. |
| Replay 10,000 during live traffic | Met | Stale overwrites: 0. Live p99 change during replay: 5.46 to 25.16 ms. All 10000 replays delivered after 20.09 to 20.11 s. |

### All measurements

#### Kill the dispatcher process 100 times

Source: `results/process-kill-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317648 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: events = 10000; kills = 100; kill_signal = SIGKILL (Process.destroyForcibly); receiver_delay_ms = 20; lease_seconds = 3

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| processes_killed | 100 | 100 | 100 | 100 | 100 to 100 |
| kills_that_left_deliveries_in_flight | 38 | 37 | 48 | 38 | 37 to 48 |
| deliveries_done_when_kills_ended | 8532 | 8337 | 5152 | 8337 | 5152 to 8532 |
| deliveries_done_at_end | 10000 | 10000 | 10000 | 10000 | 10000 to 10000 |
| events_never_received | 0 | 0 | 0 | 0 | 0 to 0 |
| requests_received | 10275 | 10256 | 10229 | 10256 | 10229 to 10275 |
| unique_events_received | 10000 | 10000 | 10000 | 10000 | 10000 to 10000 |
| duplicate_requests | 275 | 256 | 229 | 256 | 229 to 275 |
| duplicate_rate_percent | 2.75 | 2.56 | 2.29 | 2.56 | 2.29 to 2.75 |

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
| final_1.checkpoint_send_and_compute_ms | 8.15 | 10.12 | 8.28 | 8.28 | 8.15 to 10.12 |
| final_1.discarded_events_reported_missing_after_one_checkpoint | 1 | 1 | 1 | 1 | 1 to 1 |
| final_1.false_positives | 0 | 0 | 0 | 0 | 0 to 0 |
| final_1.applied_after_repair | 1000 | 1000 | 1000 | 1000 | 1000 to 1000 |
| final_1.missing_after_repair | 0 | 0 | 0 | 0 | 0 to 0 |
| final_10.events_published | 1000 | 1000 | 1000 | 1000 | 1000 to 1000 |
| final_10.events_discarded | 10 | 10 | 10 | 10 | 10 to 10 |
| final_10.applied_before_checkpoint | 990 | 990 | 990 | 990 | 990 to 990 |
| final_10.missing_reported_before_checkpoint | 0 | 0 | 0 | 0 | 0 to 0 |
| final_10.checkpoint_send_and_compute_ms | 5.14 | 5.03 | 5.85 | 5.14 | 5.03 to 5.85 |
| final_10.discarded_events_reported_missing_after_one_checkpoint | 10 | 10 | 10 | 10 | 10 to 10 |
| final_10.false_positives | 0 | 0 | 0 | 0 | 0 to 0 |
| final_10.applied_after_repair | 1000 | 1000 | 1000 | 1000 | 1000 to 1000 |
| final_10.missing_after_repair | 0 | 0 | 0 | 0 | 0 to 0 |
| final_100.events_published | 1000 | 1000 | 1000 | 1000 | 1000 to 1000 |
| final_100.events_discarded | 100 | 100 | 100 | 100 | 100 to 100 |
| final_100.applied_before_checkpoint | 900 | 900 | 900 | 900 | 900 to 900 |
| final_100.missing_reported_before_checkpoint | 0 | 0 | 0 | 0 | 0 to 0 |
| final_100.checkpoint_send_and_compute_ms | 4.36 | 4 | 4.51 | 4.36 | 4 to 4.51 |
| final_100.discarded_events_reported_missing_after_one_checkpoint | 100 | 100 | 100 | 100 | 100 to 100 |
| final_100.false_positives | 0 | 0 | 0 | 0 | 0 to 0 |
| final_100.applied_after_repair | 1000 | 1000 | 1000 | 1000 | 1000 to 1000 |
| final_100.missing_after_repair | 0 | 0 | 0 | 0 | 0 to 0 |

#### Receiver returns 200 and discards 1%

Source: `results/detection-time-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317648 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: publish_rate_per_second = 200; publish_seconds = 25; discard_percent = 1; checkpoint_interval_seconds = 1; repair_interval_seconds = 1; detection_time_definition = from the moment the receiver discards an event to the moment the receiver has stored the next checkpoint and computed it as missing

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| events_published | 5001 | 5001 | 5002 | 5001 | 5001 to 5002 |
| events_discarded_silently | 53 | 54 | 51 | 53 | 51 to 54 |
| discards_detected | 53 | 54 | 51 | 53 | 51 to 54 |
| events_applied_at_end | 5001 | 5001 | 5002 | 5001 | 5001 to 5002 |
| all_repaired | true | true | true |  |  |
| detection_p50_ms | 640.54 | 485.46 | 539.36 | 539.36 | 485.46 to 640.54 |
| detection_p95_ms | 970.65 | 970.99 | 935.76 | 970.65 | 935.76 to 970.99 |
| detection_max_ms | 995.04 | 983.62 | 1012.01 | 995.04 | 983.62 to 1012.01 |
| seconds_from_last_publish_to_all_applied | 0.2 | 1.2 | 1.2 | 1.2 | 0.2 to 1.2 |

#### Transactions commit out of order

Source: `results/out-of-order-commit-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317648 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: writer_threads = 16; events_per_writer = 500; random_delay_before_commit_ms = 0 to 20

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| events_committed | 8000 | 8000 | 8000 | 8000 | 8000 to 8000 |
| cursor_reader_saw | 2627 | 2692 | 2748 | 2692 | 2627 to 2748 |
| cursor_reader_lost | 5373 | 5308 | 5252 | 5308 | 5252 to 5373 |
| relay_saw | 8000 | 8000 | 8000 | 8000 | 8000 to 8000 |
| relay_lost | 0 | 0 | 0 | 0 | 0 to 0 |

#### One of 200 endpoints hangs

Source: `results/hung-endpoint-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317648 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: endpoints = 200; events_per_second = 300; seconds = 30; share_of_traffic_to_hung_endpoint_percent = 30; hang_seconds = 30; request_timeout_seconds = 10; circuit_breaker = default settings: opens after 5 consecutive failures; warm_up = 10 seconds of the same load with nothing hanging, discarded

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| baseline.count | 6298 | 6247 | 6341 | 6298 | 6247 to 6341 |
| baseline.p50_ms | 11.33 | 11.22 | 11.2 | 11.22 | 11.2 to 11.33 |
| baseline.p95_ms | 15 | 15.02 | 15.13 | 15.02 | 15 to 15.13 |
| baseline.p99_ms | 16.49 | 16.66 | 16.93 | 16.66 | 16.49 to 16.93 |
| baseline.max_ms | 34.44 | 25.52 | 25.89 | 25.89 | 25.52 to 34.44 |
| baseline.events_published | 9002 | 9001 | 9002 | 9002 | 9001 to 9002 |
| baseline.healthy_deliveries | 6298 | 6247 | 6341 | 6298 | 6247 to 6341 |
| baseline.healthy_deliveries_done | 6298 | 6247 | 6341 | 6298 | 6247 to 6341 |
| baseline.hung_endpoint_deliveries_done | 2704 | 2754 | 2661 | 2704 | 2661 to 2754 |
| baseline.hung_endpoint_circuit | closed | closed | closed |  |  |
| with_hung_endpoint.count | 6297 | 6247 | 6340 | 6297 | 6247 to 6340 |
| with_hung_endpoint.p50_ms | 13 | 12.51 | 14.15 | 13 | 12.51 to 14.15 |
| with_hung_endpoint.p95_ms | 17.94 | 18.34 | 22.59 | 18.34 | 17.94 to 22.59 |
| with_hung_endpoint.p99_ms | 20.65 | 20.53 | 26.03 | 20.65 | 20.53 to 26.03 |
| with_hung_endpoint.max_ms | 23.87 | 23.63 | 30.03 | 23.87 | 23.63 to 30.03 |
| with_hung_endpoint.events_published | 9001 | 9001 | 9001 | 9001 | 9001 to 9001 |
| with_hung_endpoint.healthy_deliveries | 6297 | 6247 | 6340 | 6297 | 6247 to 6340 |
| with_hung_endpoint.healthy_deliveries_done | 6297 | 6247 | 6340 | 6297 | 6247 to 6340 |
| with_hung_endpoint.hung_endpoint_deliveries_done | 0 | 0 | 0 | 0 | 0 to 0 |
| with_hung_endpoint.hung_endpoint_circuit | open or half-open | open or half-open | open or half-open |  |  |
| healthy_p99_ratio_hung_over_baseline | 1.25 | 1.23 | 1.54 | 1.25 | 1.23 to 1.54 |

#### Unordered, entity FIFO, endpoint FIFO

Source: `results/ordering-modes-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317648 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: endpoints = 4; events = 5000; deliveries = 20000; entities = 500; receiver_delay_ms = 2; max_concurrency_per_endpoint = 8; method = all events are committed and fanned out first, then the dispatcher drains the backlog; latency is time from drain start to a successful attempt; warm_up = one unordered pass, discarded

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| none.deliveries_done | 20000 | 20000 | 20000 | 20000 | 20000 to 20000 |
| none.seconds | 8.48 | 9.03 | 8.42 | 8.48 | 8.42 to 9.03 |
| none.deliveries_per_second | 2357.47 | 2214.46 | 2375.9 | 2357.47 | 2214.46 to 2375.9 |
| none.p99_ms | 8317.61 | 8862.58 | 8252.16 | 8317.61 | 8252.16 to 8862.58 |
| none.p50_ms | 4913.17 | 5394.37 | 4926.34 | 4926.34 | 4913.17 to 5394.37 |
| entity.deliveries_done | 20000 | 20000 | 20000 | 20000 | 20000 to 20000 |
| entity.seconds | 11.99 | 12.41 | 12.09 | 12.09 | 11.99 to 12.41 |
| entity.deliveries_per_second | 1668.11 | 1612.02 | 1653.82 | 1653.82 | 1612.02 to 1668.11 |
| entity.p99_ms | 11807.41 | 12237.2 | 11950.75 | 11950.75 | 11807.41 to 12237.2 |
| entity.p50_ms | 7422.53 | 7768.09 | 7514.08 | 7514.08 | 7422.53 to 7768.09 |
| endpoint.deliveries_done | 20000 | 20000 | 20000 | 20000 | 20000 to 20000 |
| endpoint.seconds | 73.95 | 64.8 | 51.59 | 64.8 | 51.59 to 73.95 |
| endpoint.deliveries_per_second | 270.46 | 308.66 | 387.66 | 308.66 | 270.46 to 387.66 |
| endpoint.p99_ms | 73141.49 | 64117.9 | 50941.84 | 64117.9 | 50941.84 to 73141.49 |
| endpoint.p50_ms | 35813.02 | 36295.64 | 34074.03 | 35813.02 | 34074.03 to 36295.64 |

#### Open REPEATABLE READ transaction under load

Not run. No result file.

#### Replay 10,000 during live traffic

Source: `results/replay-live-run*.json`, 3 runs. Hardware: 8 CPUs (Intel(R) Xeon(R) Platinum 8488C), 32317648 kB RAM, PostgreSQL 18.7. Container limits: none.

Parameters: seeded_events = 10000; entities = 500; live_events_per_second = 100; baseline_seconds = 30; seconds_with_replay_running = 40; replay_rate_limit_per_second = 500; seed_phase_discard_percent = 10

| Metric | Run 1 | Run 2 | Run 3 | Median | Min to max |
|---|---|---|---|---|---|
| replay_queued | 10000 | 10000 | 10000 | 10000 | 10000 to 10000 |
| live_without_replay.count | 2999 | 2999 | 3000 | 2999 | 2999 to 3000 |
| live_without_replay.p50_ms | 6.97 | 8.69 | 7 | 7 | 6.97 to 8.69 |
| live_without_replay.p95_ms | 10.21 | 17.22 | 10.41 | 10.41 | 10.21 to 17.22 |
| live_without_replay.p99_ms | 11.67 | 28.14 | 11.57 | 11.67 | 11.57 to 28.14 |
| live_without_replay.max_ms | 15.68 | 44.66 | 14.1 | 15.68 | 14.1 to 44.66 |
| live_during_replay.count | 3999 | 3999 | 4000 | 3999 | 3999 to 4000 |
| live_during_replay.p50_ms | 10.09 | 10.4 | 10.79 | 10.4 | 10.09 to 10.79 |
| live_during_replay.p95_ms | 31.75 | 29.49 | 31.94 | 31.75 | 29.49 to 31.94 |
| live_during_replay.p99_ms | 36.83 | 33.61 | 36.1 | 36.1 | 33.61 to 36.83 |
| live_during_replay.max_ms | 67.68 | 40.93 | 44.22 | 44.22 | 40.93 to 67.68 |
| live_p99_change_ms | 25.16 | 5.46 | 24.53 | 24.53 | 5.46 to 25.16 |
| seconds_until_all_replays_delivered | 20.09 | 20.11 | 20.1 | 20.1 | 20.09 to 20.11 |
| receiver_outcomes_after_seed.STALE | 1023 | 1008 | 1005 | 1008 | 1005 to 1023 |
| receiver_outcomes_after_seed.DUPLICATE | 8975 | 8992 | 8995 | 8992 | 8975 to 8995 |
| receiver_outcomes_after_seed.PROCESSED | 7004 | 7002 | 7003 | 7003 | 7002 to 7004 |
| stale_overwrites | 0 | 0 | 0 | 0 | 0 to 0 |
| entities_whose_final_version_differs_from_newest_published | 0 | 0 | 0 | 0 | 0 to 0 |

<!-- results:end -->

## Limits

**Security**

- The dashboard has no login. Anyone who can reach it can replay deliveries, so it needs network or proxy authentication in front of it.
- The API speaks plain HTTP and listens on all interfaces.
- Endpoint URLs are not validated. Register only URLs you trust, because the sender will call internal addresses too.
- Signing secrets are stored in the database in plain text.

**Operation**

- Nothing schedules `Retention.purge`, so finished rows accumulate until you call it.
- Nothing schedules the reconciler. It is a class exercised by tests against the fake provider, whose webhooks are an in-process callback, not HTTP. It uses one clock for its windows, so provider clock skew larger than the overlap can hide a payment.
- The migrations create tables in your database with plain names: `endpoint`, `outbox`, `delivery`, `attempt`, `sequence_counter` and `orders`.

**Scale**

- Only one relay assigns sequence numbers at a time.
- In entity FIFO mode each claim reads all pending rows of the endpoint, so its cost grows with that endpoint's backlog.
- Checkpoints are sent to endpoints one after another, so slow endpoints delay the others.
- `Receiver.missing` checks every sequence number up to the highest assigned on each call.
- The replay rate limit applies per dispatcher instance.

**Receivers**

- The TypeScript package includes only an in-memory store, for tests, and no HTTP client for redelivery requests. You supply both.
