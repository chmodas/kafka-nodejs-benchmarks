// Cross-suite interop test.
//
// Verifies two contracts:
//   (a) hdr-histogram-js encoded base64 decodes correctly under Python hdrh.
//   (b) Python `bench.reporting` can ingest a Node-produced results tree
//       (summary.json + *.hgrm.json) without error.
//
// Both checks shell out to the Python suite at ../kafka-python-benchmarks/.
// If Python isn't available, the tests skip with a clear message.

import { describe, it, expect } from "vitest";
import { execFileSync, spawnSync } from "node:child_process";
import { mkdtempSync, writeFileSync, mkdirSync, existsSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { newHistogram, writeHistogram } from "../src/metrics.ts";

const PYTHON_SUITE = "/Users/bo/sandbox/chmodas/kafka-python-benchmarks";

function pythonAvailable(): boolean {
  try {
    execFileSync("uv", ["--version"], { cwd: PYTHON_SUITE, stdio: "ignore" });
    return existsSync(join(PYTHON_SUITE, "bench", "reporting.py"));
  } catch {
    return false;
  }
}

describe("cross-suite interop", () => {
  it.skipIf(!pythonAvailable())(
    "hdr-histogram-js encoded base64 decodes in Python hdrh",
    () => {
      const tmp = mkdtempSync(join(tmpdir(), "bench-xsuite-"));
      const h = newHistogram();
      for (let i = 1; i <= 100; i++) h.recordValue(i * 1000); // 1µs..100µs
      const path = join(tmp, "ack_latency.hgrm.json");
      writeHistogram(h, path);

      const py = `
import json, sys
from hdrh.histogram import HdrHistogram
payload = json.load(open(sys.argv[1]))
h = HdrHistogram(payload["lowest"], payload["highest"], payload["sig_figs"])
h.decode_and_add(payload["encoded"].encode("ascii"))
out = {
  "count": h.get_total_count(),
  "p50": h.get_value_at_percentile(50.0),
  "max": h.get_max_value(),
}
print(json.dumps(out))
`;
      const result = spawnSync("uv", ["run", "python", "-c", py, path], {
        cwd: PYTHON_SUITE,
        encoding: "utf-8",
      });
      expect(result.status).toBe(0);
      const decoded = JSON.parse((result.stdout ?? "").trim()) as {
        count: number;
        p50: number;
        max: number;
      };
      expect(decoded.count).toBe(100);
      // Python's p50 within 1% of Node's.
      const ourP50 = h.getValueAtPercentile(50);
      expect(Math.abs(decoded.p50 - ourP50) / ourP50).toBeLessThan(0.01);
    },
  );

  it.skipIf(!pythonAvailable())(
    "Python bench.reporting ingests a Node results tree",
    () => {
      const root = mkdtempSync(join(tmpdir(), "bench-xsuite-results-"));
      const repeatDir = join(root, "kafkajs", "lat_sz1024_acks1_none_idem0_inflight8", "repeat_00");
      mkdirSync(repeatDir, { recursive: true });

      // Synthesise a minimal-but-complete Node summary + histograms.
      const h = newHistogram();
      for (let i = 1; i <= 50; i++) h.recordValue(i * 1000);
      writeHistogram(h, join(repeatDir, "ack_latency.hgrm.json"));
      writeHistogram(h, join(repeatDir, "e2e_latency.hgrm.json"));

      const summary = {
        client: "kafkajs",
        workload: "lat_sz1024_acks1_none_idem0_inflight8",
        kind: "latency",
        seed: 12345,
        topic: "test-topic",
        elapsed_seconds: 10.0,
        discard_seconds: 1.0,
        record_seconds: 9.0,
        msgs_per_sec: 5000.0,
        metrics: {
          produced: 50,
          acked: 50,
          consumed: 50,
          errors: 0,
          ack_latency_ns: {
            count: 50,
            min: h.minNonZeroValue,
            p50: h.getValueAtPercentile(50),
            p95: h.getValueAtPercentile(95),
            p99: h.getValueAtPercentile(99),
            p999: h.getValueAtPercentile(99.9),
            max: h.maxValue,
            mean: h.mean,
          },
          e2e_latency_ns: {
            count: 50,
            min: h.minNonZeroValue,
            p50: h.getValueAtPercentile(50),
            p95: h.getValueAtPercentile(95),
            p99: h.getValueAtPercentile(99),
            p999: h.getValueAtPercentile(99.9),
            max: h.maxValue,
            mean: h.mean,
          },
        },
        resource: {
          samples: 10,
          cpu_user_pct_median: 5.0,
          cpu_user_pct_max: 10.0,
          cpu_system_pct_median: 2.0,
          cpu_system_pct_max: 4.0,
          rss_bytes_median: 100_000_000,
          rss_bytes_max: 110_000_000,
        },
        consumer_group_id: "bench-consumer-abcd1234",
        buffer_error_count: 0,
      };
      writeFileSync(join(repeatDir, "summary.json"), JSON.stringify(summary, null, 2));

      const result = spawnSync("uv", ["run", "python", "-m", "bench.reporting", root], {
        cwd: PYTHON_SUITE,
        encoding: "utf-8",
      });
      expect(result.status).toBe(0);
      expect(existsSync(join(root, "summary.csv"))).toBe(true);
      expect(existsSync(join(root, "aggregated.csv"))).toBe(true);
      expect(existsSync(join(root, "REPORT.md"))).toBe(true);
    },
  );
});
