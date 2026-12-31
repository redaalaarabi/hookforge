# The slowdown with a long-open transaction: evidence

All measurements here come from `server/src/test/java/io/hookforge/server/bench/Diagnose.java`: the load of the long-snapshot
benchmark (10 endpoints, 50 events per second, so 500 deliveries per second) with a `REPEATABLE READ` transaction open, sampled
every 30 seconds. These are diagnosis runs of a few minutes, not benchmark results. Benchmark results are in `results/`.

## Before the fix

[before-samples.txt](before-samples.txt) (240 s, the code of `main`), [before-plans.txt](before-plans.txt) (`EXPLAIN (ANALYZE, BUFFERS)`
taken by `auto_explain` while the transaction was open).

| 30 s window ending at | 30 s | 90 s | 150 s | 240 s |
|---|---|---|---|---|
| Deliveries finished in the window (15000 published) | 14940 | 8775 | 5392 | 2504 |
| Pages per call, lease statement | 774 | 5176 | 8860 | 12601 |
| Pages per call, endpoints with work | 418 | 5048 | 8681 | 12400 |
| Pages per call, sequence counter upsert | 57 | 263 | 467 | 771 |

- **Dead tuple visits.** Finding the endpoints with work read 60981 index entries through `delivery_ready` and 12928 pages. The
  in-flight check read the same range to return 8 rows. The outbox reads show `Heap Fetches: 11998`: every processed row again.
- **Index bloat.** At the end of the run half of the `delivery` table was dead tuples and its partial indexes held an entry for each.
- **Lock waits.** 20 waits over 50 ms, all an `INSERT INTO delivery` waiting for `FOR KEY SHARE` on the `endpoint` row that a claim
  held `FOR UPDATE` ([before-lock-wait.txt](before-lock-wait.txt)). The reverse case does not show as a wait: the claim uses
  `SKIP LOCKED` and skips the endpoint. With only that lock changed to `FOR NO KEY UPDATE`, the old code finished 89832 and 89877
  deliveries in 180 s, against 53737 to 87399 unchanged.

## Between `deb109e` and `6cfedd6`

Deliveries finished out of about 90000 published in 180 s, one number per run ([bisect-runs.txt](bisect-runs.txt)). Runs that overlapped another run are left out.

| Code | What changed | Deliveries finished per run |
|---|---|---|
| `deb109e` | before the review fixes | 82756, 81628, 83138, 82910, 83117, 83311, 83302 |
| `e102f43` | relay locks all counter rows | 83037, 82937 |
| `bb1b27f` | relay checks for an empty outbox | 70908, 82880 |
| `365f180` | claim excludes busy entities | 82878, 82550, 82506, 39294, 39480 |
| `fed2c0b` (same server code as `6cfedd6`) | claim reads every pending delivery first | 86967, 53737, 87399, 55163, 87138 |

The same code gives very different results from run to run. All code from `deb109e` to `6cfedd6` slows down as dead entries pile
up, and on top of that some runs collapse. No run of `deb109e` collapsed in 7 tries. `365f180` and the later code each did in 2 of 5.
There are too few runs of `e102f43` and `bb1b27f` to say which change is the first.

The collapses of `365f180` were a change of query plan in the middle of the run. In one captured run
([collapse-plan.txt](collapse-plan.txt)), autovacuum analyzed `delivery` at a moment when the queue was empty. The planner then
expected one pending row and compared every pending delivery with every entry of `delivery_ready`, dead ones included: one claim
read 5104860 pages and took 9.7 s for 8 deliveries, and the run finished 30352 of 60000.

The review fixes did not introduce this. [reproduce-plan.sql](reproduce-plan.sql) sets up those statistics directly: with 1200
pending deliveries for the endpoint, the `deb109e` claim and the `365f180` claim both chose that plan and both read 614923 pages
(about 4.3 s each). That no `deb109e` run hit it is down to when autovacuum happened to analyze.

## After the fix

[after-samples.txt](after-samples.txt) (240 s), [after-plans.txt](after-plans.txt) (plans of the running instances in the last two
seconds of load). These were taken at `ff8b08e`, before the index changes described below. The benchmark results in `results/` are
from the final code.

| 30 s window ending at | 30 s | 240 s |
|---|---|---|
| Deliveries finished in the window (15000 published) | 14980 | 14990 |
| Pages per call, lease statement | 25 | 30 |
| Pages per call, endpoints with work | 154 | 71 |
| Lock waits over 50 ms (whole run) | | 0 |

The tables and indexes still grow as much as before: 240040 dead tuples in `delivery` at the end. The queries no longer pass over them.

## What CI found afterwards

The page-count tests passed here and failed on GitHub's smaller runners: a claim read about 250 pages where the limit was about 237.
The planner sometimes served the lookup of pending retries from the unique index on `(endpoint_id, event_id, lane)`, which holds every
delivery the endpoint ever had. It could do the same with the unique index on `(endpoint_id, seq)`. Both are now built on expressions
that no query uses, and a test fails if any index holding finished deliveries is searchable by the columns that pending lookups use.

CI also failed once in the stress test, on a race in the test itself: a replay between its two reads made a finished delivery look as
if it had been pending throughout. The test now holds replays back while it compares.
