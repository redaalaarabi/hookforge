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

function build() {
  const dir = join(root, "results");
  const files = existsSync(dir) ? readdirSync(dir).filter((f) => f.endsWith(".json")).sort() : [];
  const byScenario = new Map();
  for (const f of files) {
    const r = JSON.parse(readFileSync(join(dir, f), "utf8"));
    if (!byScenario.has(r.scenario)) byScenario.set(r.scenario, []);
    byScenario.get(r.scenario).push(r);
  }
  const lines = [];
  for (const name of Object.keys(titles)) {
    const runs = (byScenario.get(name) ?? []).sort((a, b) => a.run - b.run);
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
