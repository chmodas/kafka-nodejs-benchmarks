import { describe, it, expect } from "vitest";
import {
  LatencyMetrics,
  ResourceSampler,
  newHistogram,
  percentiles,
  writeHistogram,
  median,
} from "../src/metrics.ts";
import { mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

describe("LatencyMetrics", () => {
  it("returns count=0 for an empty summary (matches Python's _percentiles)", () => {
    const m = new LatencyMetrics();
    expect(m.summary().ack_latency_ns).toEqual({ count: 0 });
    expect(m.summary().e2e_latency_ns).toEqual({ count: 0 });
  });

  it("records ack/e2e latencies and reports percentiles", () => {
    const m = new LatencyMetrics();
    for (let i = 1; i <= 10_000; i++) {
      m.recordAck(i * 1000); // 1 µs .. 10 ms in 1 µs steps
    }
    const ack = m.summary().ack_latency_ns;
    expect(ack.count).toBe(10_000);
    expect(m.acked).toBe(10_000);
    // p50 of 1..10000 is ~5000 µs = 5_000_000 ns; HDR is bucketed so allow ±1%.
    expect(ack.p50).toBeGreaterThan(4_950_000);
    expect(ack.p50).toBeLessThan(5_050_000);
    expect(ack.p99).toBeGreaterThan(9_800_000);
    expect(ack.p99).toBeLessThan(10_100_000);
  });

  it("preserves acked == ack_latency_ns.count invariant on clamp", () => {
    const m = new LatencyMetrics();
    m.recordAck(0);
    m.recordAck(-1);
    m.recordAck(Number.NaN);
    expect(m.acked).toBe(3);
    // All three are clamped to LOWEST_NS so the count matches.
    expect(m.summary().ack_latency_ns.count).toBe(3);
  });
});

describe("percentiles", () => {
  it("returns {count: 0} for an empty histogram", () => {
    expect(percentiles(newHistogram())).toEqual({ count: 0 });
  });
});

describe("writeHistogram", () => {
  it("writes the envelope shape with all required fields", () => {
    const tmp = mkdtempSync(join(tmpdir(), "bench-metrics-"));
    const h = newHistogram();
    h.recordValue(1500);
    h.recordValue(2500);
    const path = join(tmp, "hist.json");
    writeHistogram(h, path);
    const parsed = JSON.parse(readFileSync(path, "utf-8"));
    expect(parsed.lowest).toBe(1000);
    expect(parsed.highest).toBe(60_000_000_000);
    expect(parsed.sig_figs).toBe(3);
    expect(typeof parsed.encoded).toBe("string");
    expect(parsed.encoded.length).toBeGreaterThan(0);
    expect(parsed.summary.count).toBe(2);
  });
});

describe("ResourceSampler", () => {
  it("double-stop does not throw", () => {
    const s = new ResourceSampler(20);
    s.start();
    s.stop();
    s.stop();
    expect(s.summary().samples).toBe(0);
  });

  it("collects samples while running", async () => {
    const s = new ResourceSampler(20);
    s.start();
    await new Promise((res) => setTimeout(res, 120));
    s.stop();
    expect(s.summary().samples).toBeGreaterThan(0);
  });
});

describe("median", () => {
  it("handles odd-length", () => {
    expect(median([3, 1, 2])).toBe(2);
  });
  it("handles even-length", () => {
    expect(median([1, 2, 3, 4])).toBe(2.5);
  });
  it("returns 0 for empty input", () => {
    expect(median([])).toBe(0);
  });
});
