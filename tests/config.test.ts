import { describe, it, expect } from "vitest";
import { allWorkloads, byName, workloadsFor } from "../src/config.ts";

describe("workload matrix", () => {
  it("matches the locked count for each kind", () => {
    const all = allWorkloads();
    // latency: 3 sizes × 2 comps × (2 acks × 1 idem=False + 1 acks × 1 idem=True) × 3 inflights = 54
    expect(workloadsFor("latency").length).toBe(54);
    // throughput: 2 sizes × 3 comps × 3 partitions × 2 idem = 36
    expect(workloadsFor("throughput").length).toBe(36);
    // consumer: 2 sizes × 2 scenarios = 4
    expect(workloadsFor("consumer-throughput").length).toBe(2);
    expect(workloadsFor("fetch-latency").length).toBe(2);
    // rebalance: 1
    expect(workloadsFor("rebalance").length).toBe(1);
    expect(all.length).toBe(54 + 36 + 4 + 1);
  });

  it("names are unique", () => {
    const all = allWorkloads();
    const names = new Set(all.map((w) => w.name));
    expect(names.size).toBe(all.length);
  });

  it("byName resolves a known latency workload", () => {
    const w = byName("lat_sz1024_acks1_none_idem0_inflight8");
    expect(w.kind).toBe("latency");
    expect(w.messageSizeBytes).toBe(1024);
    expect(w.inFlight).toBe(8);
    expect(w.producer.acks).toBe(1);
    expect(w.producer.compression).toBe("none");
    expect(w.producer.enableIdempotence).toBe(false);
  });

  it("throws for unknown workload", () => {
    expect(() => byName("nope")).toThrow(/unknown workload/);
  });

  it("idempotent latency cells use acks=all", () => {
    const idems = workloadsFor("latency").filter((w) => w.producer.enableIdempotence);
    for (const w of idems) {
      expect(w.producer.acks).toBe("all");
      expect(w.name).toMatch(/acksall/);
    }
  });

  it("latency names match the canonical regex", () => {
    const re = /^lat_sz(64|1024|10240)_acks(0|1|all)_(none|lz4)_idem[01]_inflight(1|8|64)$/;
    for (const w of workloadsFor("latency")) {
      expect(w.name).toMatch(re);
    }
  });

  it("throughput names match the canonical regex", () => {
    const re = /^thr_sz(1024|10240)_(none|lz4|zstd)_p(1|4|16)_idem[01]$/;
    for (const w of workloadsFor("throughput")) {
      expect(w.name).toMatch(re);
    }
  });
});
