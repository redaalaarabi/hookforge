#!/usr/bin/env node
// Builds the benchmark tables in README.md from results/*.json.
// Usage: node scripts/results-table.mjs          rewrite the section between the markers
//        node scripts/results-table.mjs --check  exit 1 if README.md is out of date
import { readFileSync, readdirSync, writeFileSync, existsSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const START = "<!-- results:start -->";
const END = "<!-- results:end -->";

const titles = {
  "process-kill": "Kill the dispatcher process 100 times",
  "commit-relay-crash": "Crash between commit and relay",
  "drop-final-n": "Drop the final N events",
  "detection-time": "Receiver returns 200 and discards 1%",
  "out-of-order-commit": "Transactions commit out of order",
  "hung-endpoint": "One of 200 endpoints hangs",
  "ordering-modes": "Unordered, entity FIFO, endpoint FIFO",
  "long-snapshot": "Open REPEATABLE READ transaction under load",
  "replay-live": "Replay 10,000 during live traffic",
};

function flatten(obj, prefix = "", out = {}) {
  for (const [k, v] of Object.entries(obj)) {
    const key = prefix ? `${prefix}.${k}` : k;
    if (v !== null && typeof v === "object" && !Array.isArray(v)) flatten(v, key, out);
    else out[key] = v;
  }
  return out;
}

function median(xs) {
  const s = [...xs].sort((a, b) => a - b);
  const m = Math.floor(s.length / 2);
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
}

const fmt = (n) => (Number.isInteger(n) ? String(n) : String(Math.round(n * 100) / 100));

const range = (runs, pick) => {
  const v = runs.map(pick);
  const lo = Math.min(...v), hi = Math.max(...v);
  return lo === hi ? fmt(lo) : `${fmt(lo)} to ${fmt(hi)}`;
};
const verdict = (ok) => (ok ? "Met" : "**Not met**");

/** One row per SPEC.md test: [verdict, what the runs show]. Every number is computed from the result files. */
const summaries = {
  "process-kill": (r) => [
    verdict(r.every((x) => x.metrics.events_never_received === 0 && x.metrics.processes_killed === 100)),
    `Events never received: ${range(r, (x) => x.metrics.events_never_received)}. Duplicate rate: ${range(r, (x) => x.metrics.duplicate_rate_percent)} percent. Kills that left deliveries in flight: ${range(r, (x) => x.metrics.kills_that_left_deliveries_in_flight)} of 100.`,
  ],
  "commit-relay-crash": (r) => [
    verdict(r.every((x) => x.metrics.deliveries_never_received === 0 && x.metrics.endpoints_with_a_sequence_gap_or_repeat === 0)),
    `Killed per run: ${range(r, (x) => x.metrics.publisher_processes_killed)} application processes after they committed, ${range(r, (x) => x.metrics.relay_processes_killed)} relay processes mid-work. Deliveries never received: ${range(r, (x) => x.metrics.deliveries_never_received)} of ${range(r, (x) => x.metrics.deliveries_expected)}. Endpoints with a sequence gap or repeat: ${range(r, (x) => x.metrics.endpoints_with_a_sequence_gap_or_repeat)}.`,
  ],
  "detection-time": (r) => [
    verdict(r.every((x) => x.metrics.all_repaired && x.metrics.discards_detected === x.metrics.events_discarded_silently)),
    `Discards detected: ${r.map((x) => `${x.metrics.discards_detected} of ${x.metrics.events_discarded_silently}`).join(", ")}. Detection p95: ${range(r, (x) => x.metrics.detection_p95_ms)} ms with a ${r[0].params.checkpoint_interval_seconds} s checkpoint interval.`,
  ],
  "drop-final-n": (r) => {
    const cases = r.flatMap((x) => Object.values(x.metrics));
    return [
      verdict(cases.every((c) => c.discarded_events_reported_missing_after_one_checkpoint === c.events_discarded && c.false_positives === 0 && c.missing_after_repair === 0)),
      `For N = ${r[0].params.final_events_discarded}: one checkpoint reported every discarded event in ${cases.filter((c) => c.discarded_events_reported_missing_after_one_checkpoint === c.events_discarded).length} of ${cases.length} cases, with ${cases.reduce((n, c) => n + c.false_positives, 0)} false positives.`,
    ];
  },
  "out-of-order-commit": (r) => [
    verdict(r.every((x) => x.metrics.relay_lost === 0 && x.metrics.cursor_reader_lost > 0)),
    `A reader polling by \`id > last_seen\` lost ${range(r, (x) => x.metrics.cursor_reader_lost)} of ${range(r, (x) => x.metrics.events_committed)} events. The relay lost ${range(r, (x) => x.metrics.relay_lost)}.`,
  ],
  "hung-endpoint": (r) => [
    verdict(r.every((x) => x.metrics.healthy_p99_ratio_hung_over_baseline <= 2)),
    `Healthy p99 with the hung endpoint divided by baseline p99: ${range(r, (x) => x.metrics.healthy_p99_ratio_hung_over_baseline)} (limit 2).`,
  ],
  "ordering-modes": (r) => {
    const med = (k, f) => fmt(median(r.map((x) => x.metrics[k][f])));
    return [
      "Measured",
      `Median deliveries per second: unordered ${med("none", "deliveries_per_second")}, entity FIFO ${med("entity", "deliveries_per_second")}, endpoint FIFO ${med("endpoint", "deliveries_per_second")}. Median p99 (queue time while draining a backlog): ${med("none", "p99_ms")}, ${med("entity", "p99_ms")} and ${med("endpoint", "p99_ms")} ms.`,
    ];
  },
  "long-snapshot": (r) => {
    const c = (x) => x.metrics.control, o = (x) => x.metrics.with_open_repeatable_read_transaction;
    const seconds = r[0].params.seconds_per_phase;
    return [
      seconds >= 900 ? "Measured" : `Measured for ${seconds} s, SPEC.md asks for 900 s`,
      `Control, then with the transaction open. \`delivery\` dead tuples: ${range(r, (x) => c(x).table_delivery.dead_tuples)}, then ${range(r, (x) => o(x).table_delivery.dead_tuples)}. \`delivery\` size in bytes: ${range(r, (x) => c(x).table_delivery.total_size_bytes)}, then ${range(r, (x) => o(x).table_delivery.total_size_bytes)}. Claim round p99: ${range(r, (x) => c(x).claim_round_p99_ms)} ms, then ${range(r, (x) => o(x).claim_round_p99_ms)} ms. Delivery p99, counting finished deliveries only: ${range(r, (x) => c(x).delivery_latency.p99_ms)} ms, then ${range(r, (x) => o(x).delivery_latency.p99_ms)} ms. Deliveries finished: ${range(r, (x) => c(x).delivery_latency.count)}, then ${range(r, (x) => o(x).delivery_latency.count)}. Fanned out but not delivered at the end: ${range(r, (x) => c(x).deliveries_not_done_at_end)}, then ${range(r, (x) => o(x).deliveries_not_done_at_end)}. Events never fanned out: ${range(r, (x) => c(x).events_not_relayed_at_end)}, then ${range(r, (x) => o(x).events_not_relayed_at_end)}.`,
    ];
  },
  "replay-live": (r) => [
    verdict(r.every((x) => x.metrics.stale_overwrites === 0 && x.metrics.entities_whose_final_version_differs_from_newest_published === 0)),
    `Stale overwrites: ${range(r, (x) => x.metrics.stale_overwrites)}. Live p99 change during replay: ${range(r, (x) => x.metrics.live_p99_change_ms)} ms. All ${range(r, (x) => x.metrics.replay_queued)} replays delivered after ${range(r, (x) => x.metrics.seconds_until_all_replays_delivered)} s.`,
  ],
};

function build() {
  const dir = join(root, "results");
  const files = existsSync(dir) ? readdirSync(dir).filter((f) => f.endsWith(".json")).sort() : [];
  const byScenario = new Map();
  const commits = new Set();
  for (const f of files) {
    const r = JSON.parse(readFileSync(join(dir, f), "utf8"));
    if (!r.commit) throw new Error(`results/${f} does not record a commit`);
    commits.add(r.commit);
    if (!byScenario.has(r.scenario)) byScenario.set(r.scenario, []);
    byScenario.get(r.scenario).push(r);
  }
  if (commits.size > 1) throw new Error(`result files come from different commits: ${[...commits].join(", ")}`);
  for (const runs of byScenario.values()) runs.sort((a, b) => a.run - b.run);

  const lines = [`All result files were measured at commit \`${[...commits][0] ?? "none"}\`.`, "", "### Against the SPEC.md criteria", "", "| Test | Outcome | What the runs show |", "|---|---|---|"];
  for (const name of Object.keys(titles)) {
    const runs = byScenario.get(name) ?? [];
    const [outcome, text] = runs.length ? summaries[name](runs) : ["Not run", "No result file."];
    lines.push(`| ${titles[name]} | ${outcome} | ${text} |`);
  }
  lines.push("", "### All measurements", "");
  for (const name of Object.keys(titles)) {
    const runs = byScenario.get(name) ?? [];
    lines.push(`#### ${titles[name]}`, "");
    if (runs.length === 0) {
      lines.push("Not run. No result file.", "");
      continue;
    }
    const hw = runs[0].hardware;
    lines.push(`Source: \`results/${name}-run*.json\`, ${runs.length} run${runs.length > 1 ? "s" : ""}. Hardware: ${hw.cpus_visible_to_jvm} CPUs (${hw.cpu_model}), ${hw.memory_total} RAM, PostgreSQL ${hw.postgresql.split(" ")[0]}. Container limits: none.`, "");
    const params = flatten(runs[0].params);
    lines.push("Parameters: " + Object.entries(params).map(([k, v]) => `${k} = ${v}`).join("; "), "");
    const flat = runs.map((r) => flatten(r.metrics));
    const keys = Object.keys(flat[0]);
    const header = ["Metric", ...runs.map((r) => `Run ${r.run}`), "Median", "Min to max"];
    lines.push(`| ${header.join(" | ")} |`, `|${header.map(() => "---").join("|")}|`);
    for (const k of keys) {
      const vals = flat.map((f) => f[k]);
      const numeric = vals.every((v) => typeof v === "number" && Number.isFinite(v));
      const cells = vals.map((v) => (typeof v === "number" ? fmt(v) : String(v)));
      const tail = numeric && runs.length > 1 ? [fmt(median(vals)), `${fmt(Math.min(...vals))} to ${fmt(Math.max(...vals))}`] : ["", ""];
      lines.push(`| ${k} | ${cells.join(" | ")} | ${tail.join(" | ")} |`);
    }
    lines.push("");
  }
  return lines.join("\n");
}

const readme = join(root, "README.md");
const text = readFileSync(readme, "utf8");
const a = text.indexOf(START), b = text.indexOf(END);
if (a < 0 || b < 0) {
  console.error("README.md is missing the results markers");
  process.exit(2);
}
const next = text.slice(0, a + START.length) + "\n" + build() + "\n" + text.slice(b);
if (process.argv.includes("--check")) {
  if (next !== text) {
    console.error("README.md result tables are out of date. Run: node scripts/results-table.mjs");
    process.exit(1);
  }
  console.log("README.md result tables match results/*.json");
} else {
  writeFileSync(readme, next);
  console.log("README.md updated");
}
