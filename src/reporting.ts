// Aggregate per-repeat summaries into CSV + REPORT.md.
//
// Walks <results>/<client>/<workload>/repeat_*/summary.json, computes median /
// min / IQR per (client, workload) over repeats, writes:
//
//   - summary.csv     – flat, one row per repeat
//   - aggregated.csv  – one row per (client, workload)
//   - REPORT.md       – human-readable tables
//

import { readdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { join } from "node:path";

import { median } from "./metrics.ts";

const PERCENTILE_KEYS = ["min", "p50", "p95", "p99", "p999", "max"] as const;
type PercentileKey = (typeof PERCENTILE_KEYS)[number];
const NS_PER_US = 1000;

interface SummaryFile {
  client: string;
  workload: string;
  kind: string;
  seed: number;
  elapsed_seconds: number;
  msgs_per_sec: number;
  metrics: {
    produced: number;
    acked: number;
    consumed: number;
    errors: number;
    ack_latency_ns: Record<string, number>;
    e2e_latency_ns: Record<string, number>;
  };
  resource?: Record<string, number | undefined>;
  buffer_error_count?: number;
}

function isDir(p: string): boolean {
  try {
    return statSync(p).isDirectory();
  } catch {
    return false;
  }
}

function listSubdirs(parent: string): string[] {
  try {
    return readdirSync(parent)
      .map((n) => join(parent, n))
      .filter(isDir)
      .sort();
  } catch {
    return [];
  }
}

function walkRepeats(root: string): SummaryFile[] {
  const rows: SummaryFile[] = [];
  for (const clientDir of listSubdirs(root)) {
    for (const workloadDir of listSubdirs(clientDir)) {
      for (const repeatDir of listSubdirs(workloadDir)) {
        const p = join(repeatDir, "summary.json");
        try {
          const text = readFileSync(p, "utf-8");
          rows.push(JSON.parse(text) as SummaryFile);
        } catch {
          // Skip directories without a summary.json (e.g. partial runs).
        }
      }
    }
  }
  return rows;
}

function pctUs(p: Record<string, number>, key: PercentileKey): number | null {
  const v = p[key];
  if (v === undefined) return null;
  return Math.round((v / NS_PER_US) * 1000) / 1000;
}

interface FlatRow {
  client: string;
  workload: string;
  kind: string;
  seed: number;
  elapsed_seconds: number;
  msgs_per_sec: number;
  produced: number;
  acked: number;
  consumed: number;
  errors: number;
  cpu_user_pct_median: number | null;
  cpu_system_pct_median: number | null;
  rss_bytes_max: number | null;
  buffer_error_count: number;
  [percentileColumn: string]: string | number | null;
}

function flattenRow(s: SummaryFile): FlatRow {
  const row: FlatRow = {
    client: s.client,
    workload: s.workload,
    kind: s.kind,
    seed: s.seed,
    elapsed_seconds: s.elapsed_seconds,
    msgs_per_sec: s.msgs_per_sec,
    produced: s.metrics.produced,
    acked: s.metrics.acked,
    consumed: s.metrics.consumed,
    errors: s.metrics.errors,
    cpu_user_pct_median: s.resource?.cpu_user_pct_median ?? null,
    cpu_system_pct_median: s.resource?.cpu_system_pct_median ?? null,
    rss_bytes_max: s.resource?.rss_bytes_max ?? null,
    buffer_error_count: s.buffer_error_count ?? 0,
  };
  for (const stage of ["ack", "e2e"] as const) {
    const p = stage === "ack" ? s.metrics.ack_latency_ns : s.metrics.e2e_latency_ns;
    for (const k of PERCENTILE_KEYS) {
      row[`${stage}_${k}_us`] = pctUs(p, k);
    }
  }
  return row;
}

function csvEscape(v: unknown): string {
  if (v === null || v === undefined) return "";
  const s = String(v);
  if (s.includes(",") || s.includes('"') || s.includes("\n")) {
    return `"${s.replace(/"/g, '""')}"`;
  }
  return s;
}

function writeCsv(rows: ReadonlyArray<Record<string, unknown> | object>, path: string): void {
  if (rows.length === 0) return;
  const first = rows[0] as Record<string, unknown>;
  const header = Object.keys(first);
  const lines: string[] = [header.join(",")];
  for (const r of rows) {
    const rec = r as Record<string, unknown>;
    lines.push(header.map((k) => csvEscape(rec[k])).join(","));
  }
  writeFileSync(path, `${lines.join("\n")}\n`);
}

function iqr(values: readonly number[]): number {
  if (values.length < 4) return 0;
  const sorted = [...values].sort((a, b) => a - b);
  const n = sorted.length;
  // Exclusive linear-interpolation quartiles (matches Python's
  // statistics.quantiles with n=4 and method="exclusive"):
  // positions are (n+1)/4 and 3*(n+1)/4, 1-indexed.
  const q1Pos = (n + 1) / 4 - 1;
  const q3Pos = (3 * (n + 1)) / 4 - 1;
  const interp = (pos: number) => {
    const lo = Math.floor(pos);
    const hi = Math.ceil(pos);
    if (lo === hi) return sorted[lo] as number;
    const frac = pos - lo;
    return (sorted[lo] as number) * (1 - frac) + (sorted[hi] as number) * frac;
  };
  return interp(q3Pos) - interp(q1Pos);
}

interface AggRow {
  client: string;
  workload: string;
  kind: string;
  repeats: number;
  ack_p50_us_median: number;
  ack_p99_us_median: number;
  ack_p99_us_min: number;
  ack_p99_us_iqr: number;
  e2e_p99_us_median: number;
  msgs_per_sec_median: number;
  msgs_per_sec_max: number;
}

function aggregate(rows: readonly SummaryFile[]): AggRow[] {
  const byPair = new Map<string, SummaryFile[]>();
  for (const r of rows) {
    const k = `${r.client}|${r.workload}`;
    const list = byPair.get(k);
    if (list) list.push(r);
    else byPair.set(k, [r]);
  }
  const out: AggRow[] = [];
  for (const group of byPair.values()) {
    const first = group[0] as SummaryFile;
    const ackP50 = group.map((r) => r.metrics.ack_latency_ns.p50 ?? 0);
    const ackP99 = group.map((r) => r.metrics.ack_latency_ns.p99 ?? 0);
    const e2eP99 = group.map((r) => r.metrics.e2e_latency_ns.p99 ?? 0);
    const rates = group.map((r) => r.msgs_per_sec);
    const round3 = (n: number) => Math.round(n * 1000) / 1000;
    const round1 = (n: number) => Math.round(n * 10) / 10;
    out.push({
      client: first.client,
      workload: first.workload,
      kind: first.kind,
      repeats: group.length,
      ack_p50_us_median: round3(median(ackP50) / NS_PER_US),
      ack_p99_us_median: round3(median(ackP99) / NS_PER_US),
      ack_p99_us_min: round3(Math.min(...ackP99) / NS_PER_US),
      ack_p99_us_iqr: round3(iqr(ackP99) / NS_PER_US),
      e2e_p99_us_median: round3(median(e2eP99) / NS_PER_US),
      msgs_per_sec_median: round1(median(rates)),
      msgs_per_sec_max: round1(Math.max(...rates)),
    });
  }
  return out;
}

function writeReport(agg: readonly AggRow[], _rows: readonly SummaryFile[], path: string): void {
  const byKind = new Map<string, AggRow[]>();
  for (const r of agg) {
    const list = byKind.get(r.kind);
    if (list) list.push(r);
    else byKind.set(r.kind, [r]);
  }
  const out: string[] = ["# Benchmark report", ""];
  if (agg.length > 0) {
    const maxRepeats = Math.max(...agg.map((r) => r.repeats));
    out.push(`Repeats per (client, workload): up to ${maxRepeats}`, "");
  }
  for (const [kind, group] of [...byKind.entries()].sort(([a], [b]) => a.localeCompare(b))) {
    out.push(`## ${kind}`, "");
    out.push(
      "| client | workload | ack p50 (µs) | ack p99 median (µs) | " +
        "ack p99 min (µs) | ack p99 IQR (µs) | e2e p99 median (µs) | msgs/s median |",
    );
    out.push("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |");
    const sorted = [...group].sort((a, b) => {
      const c = a.workload.localeCompare(b.workload);
      return c !== 0 ? c : a.client.localeCompare(b.client);
    });
    for (const r of sorted) {
      out.push(
        `| ${r.client} | ${r.workload} | ${r.ack_p50_us_median} | ` +
          `${r.ack_p99_us_median} | ${r.ack_p99_us_min} | ${r.ack_p99_us_iqr} | ` +
          `${r.e2e_p99_us_median} | ${r.msgs_per_sec_median} |`,
      );
    }
    out.push("");
  }
  writeFileSync(path, `${out.join("\n")}\n`);
}

async function main(): Promise<number> {
  const args = process.argv.slice(2);
  if (args.length === 0) {
    // eslint-disable-next-line no-console
    console.error("usage: reporting <results-dir>");
    return 2;
  }
  const root = args[0] as string;
  if (!isDir(root)) {
    // eslint-disable-next-line no-console
    console.error(`not a directory: ${root}`);
    return 2;
  }
  const rows = walkRepeats(root);
  const agg = aggregate(rows);
  writeCsv(rows.map(flattenRow), join(root, "summary.csv"));
  writeCsv(agg, join(root, "aggregated.csv"));
  writeReport(agg, rows, join(root, "REPORT.md"));
  // eslint-disable-next-line no-console
  console.log(`wrote ${rows.length} rows, ${agg.length} aggregated entries to ${root}`);
  return 0;
}

if (import.meta.url === `file://${process.argv[1]}`) {
  main().then(
    (code) => process.exit(code),
    (err) => {
      // eslint-disable-next-line no-console
      console.error(err);
      process.exit(1);
    },
  );
}

export { walkRepeats, aggregate, flattenRow, writeCsv, writeReport, iqr };
