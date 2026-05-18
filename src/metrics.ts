// Latency histograms and resource sampling.
//
// HDR histogram is configured for nanosecond latency with sub-microsecond
// resolution up to a 60-second ceiling. The resource sampler is a light
// interval timer that records user-CPU, system-CPU, and RSS at a fixed
// cadence.

import { writeFileSync, mkdirSync } from "node:fs";
import { dirname } from "node:path";
import * as hdr from "hdr-histogram-js";

export const LOWEST_NS = 1_000; // 1 µs resolution floor
export const HIGHEST_NS = 60_000_000_000; // 60 s ceiling
export const SIGNIFICANT_FIGURES = 3;

export type Histogram = hdr.Histogram;

export function newHistogram(): Histogram {
  return hdr.build({
    lowestDiscernibleValue: LOWEST_NS,
    highestTrackableValue: HIGHEST_NS,
    numberOfSignificantValueDigits: SIGNIFICANT_FIGURES,
    bitBucketSize: 64,
    autoResize: false,
    useWebAssembly: false,
  });
}

export interface PercentileSummary {
  count: number;
  min?: number;
  p50?: number;
  p95?: number;
  p99?: number;
  p999?: number;
  max?: number;
  mean?: number;
}

export function percentiles(h: Histogram): PercentileSummary {
  if (h.totalCount === 0) return { count: 0 };
  return {
    count: h.totalCount,
    min: h.minNonZeroValue,
    p50: h.getValueAtPercentile(50),
    p95: h.getValueAtPercentile(95),
    p99: h.getValueAtPercentile(99),
    p999: h.getValueAtPercentile(99.9),
    max: h.maxValue,
    mean: h.mean,
  };
}

export interface MetricsSummary {
  produced: number;
  acked: number;
  consumed: number;
  errors: number;
  ack_latency_ns: PercentileSummary;
  e2e_latency_ns: PercentileSummary;
}

export class LatencyMetrics {
  readonly ack: Histogram = newHistogram();
  readonly endToEnd: Histogram = newHistogram();
  produced = 0;
  acked = 0;
  consumed = 0;
  errors = 0;

  // Caller converts hrtime bigint to Number at this boundary. Safe for the
  // [1000, 60_000_000_000] ns range – well below Number.MAX_SAFE_INTEGER.
  //
  // Non-positive latency values (which can only arise from a non-monotonic
  // clock – practically impossible since process.hrtime.bigint is monotonic
  // within a process) are clamped to LOWEST_NS so that
  // `acked === ack_latency_ns.count` holds as an invariant.
  recordAck(latencyNs: number): void {
    this.acked++;
    this.ack.recordValue(
      Math.max(LOWEST_NS, Math.min(Number.isFinite(latencyNs) ? latencyNs : LOWEST_NS, HIGHEST_NS)),
    );
  }

  recordE2e(latencyNs: number): void {
    this.consumed++;
    this.endToEnd.recordValue(
      Math.max(LOWEST_NS, Math.min(Number.isFinite(latencyNs) ? latencyNs : LOWEST_NS, HIGHEST_NS)),
    );
  }

  summary(): MetricsSummary {
    return {
      produced: this.produced,
      acked: this.acked,
      consumed: this.consumed,
      errors: this.errors,
      ack_latency_ns: percentiles(this.ack),
      e2e_latency_ns: percentiles(this.endToEnd),
    };
  }
}

export function writeHistogram(h: Histogram, path: string): void {
  mkdirSync(dirname(path), { recursive: true });
  const payload = {
    lowest: LOWEST_NS,
    highest: HIGHEST_NS,
    sig_figs: SIGNIFICANT_FIGURES,
    encoded: hdr.encodeIntoCompressedBase64(h),
    summary: percentiles(h),
  };
  writeFileSync(path, JSON.stringify(payload));
}

// ---------------------------------------------------------------------------
// Resource sampler
// ---------------------------------------------------------------------------

interface ResourceSample {
  cpuUserPct: number;
  cpuSystemPct: number;
  rssBytes: number;
}

export interface ResourceSummary {
  samples: number;
  cpu_user_pct_median?: number;
  cpu_user_pct_max?: number;
  cpu_system_pct_median?: number;
  cpu_system_pct_max?: number;
  rss_bytes_median?: number;
  rss_bytes_max?: number;
}

// `cpu_*_pct` values are summed across all threads of this process, so on a
// machine with N cores they can exceed 100 (up to ~N*100 when all threads are
// CPU-bound). librdkafka's broker threads contribute to the total, which is
// what we want for measuring total client cost. Matches Python
// `psutil.Process().cpu_times()` semantics. Downstream readers must NOT
// assume the value is bounded by 100.
export class ResourceSampler {
  private readonly intervalMs: number;
  private timer: NodeJS.Timeout | null = null;
  private lastWallNs = 0n;
  private lastUsage: NodeJS.CpuUsage = { user: 0, system: 0 };
  private readonly samples: ResourceSample[] = [];

  constructor(intervalMs = 100) {
    this.intervalMs = intervalMs;
  }

  start(): void {
    if (this.timer !== null) return;
    this.lastUsage = process.cpuUsage();
    this.lastWallNs = process.hrtime.bigint();
    this.timer = setInterval(() => this.sample(), this.intervalMs);
    // Detach from the event loop so the timer doesn't keep Node alive on its own.
    this.timer.unref();
  }

  stop(): void {
    if (this.timer !== null) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }

  private sample(): void {
    const nowNs = process.hrtime.bigint();
    const elapsedNs = nowNs - this.lastWallNs;
    if (elapsedNs <= 0n) return;
    const usage = process.cpuUsage(this.lastUsage);
    this.lastUsage = process.cpuUsage();
    this.lastWallNs = nowNs;
    const elapsedSec = Number(elapsedNs) / 1e9;
    // cpuUsage delta is in microseconds.
    const userSec = usage.user / 1e6;
    const sysSec = usage.system / 1e6;
    this.samples.push({
      cpuUserPct: (100 * userSec) / elapsedSec,
      cpuSystemPct: (100 * sysSec) / elapsedSec,
      rssBytes: process.memoryUsage.rss(),
    });
  }

  summary(): ResourceSummary {
    if (this.samples.length === 0) return { samples: 0 };
    const users = this.samples.map((s) => s.cpuUserPct);
    const systems = this.samples.map((s) => s.cpuSystemPct);
    const rss = this.samples.map((s) => s.rssBytes);
    return {
      samples: this.samples.length,
      cpu_user_pct_median: median(users),
      cpu_user_pct_max: Math.max(...users),
      cpu_system_pct_median: median(systems),
      cpu_system_pct_max: Math.max(...systems),
      rss_bytes_median: Math.round(median(rss)),
      rss_bytes_max: Math.max(...rss),
    };
  }
}

export function median(values: readonly number[]): number {
  if (values.length === 0) return 0;
  const sorted = [...values].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  if (sorted.length % 2 === 1) {
    return sorted[mid] as number;
  }
  return ((sorted[mid - 1] as number) + (sorted[mid] as number)) / 2;
}
