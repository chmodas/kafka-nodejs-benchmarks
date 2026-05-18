// Exercises the real produceForDuration exported from runner.ts via a fake
// producer. Verifies: gate filtering, semaphore enforces N-in-flight, sync
// throw releases the semaphore (no deadlock at inFlight=1).

import { describe, it, expect } from "vitest";

import { LatencyMetrics } from "../src/metrics.ts";
import { produceForDuration } from "../src/runner.ts";

class FakeProducer {
  concurrent = 0;
  maxConcurrent = 0;
  failNextSync = false;
  produced = 0;
  // Match the structural shape of ProducerClient that produceForDuration uses.
  produceAsync(
    _topic: string,
    _key: Buffer,
    _value: Buffer,
    _produceTsNs: bigint,
    onAck: (ackLatencyNs: bigint, err: Error | null) => void,
  ): void {
    if (this.failNextSync) {
      this.failNextSync = false;
      throw new Error("sync throw");
    }
    this.concurrent++;
    this.maxConcurrent = Math.max(this.maxConcurrent, this.concurrent);
    this.produced++;
    setTimeout(() => {
      this.concurrent--;
      onAck(1_000_000n, null);
    }, 1);
  }
}

class Gate {
  startNs: bigint = 0n;
  isOpen(): boolean {
    return this.startNs > 0n;
  }
}

async function settle(p: FakeProducer): Promise<void> {
  while (p.concurrent > 0) await new Promise((r) => setTimeout(r, 5));
}

describe("produceForDuration (real function)", () => {
  it("semaphore caps in-flight at N", async () => {
    const p = new FakeProducer();
    const m = new LatencyMetrics();
    const gate = new Gate();
    await produceForDuration(p, "topic", 1, 64, 4, 0.08, m, gate);
    await settle(p);
    expect(p.maxConcurrent).toBeLessThanOrEqual(4);
    expect(p.maxConcurrent).toBeGreaterThan(0);
  });

  it("gate closed means no acks are recorded", async () => {
    const p = new FakeProducer();
    const m = new LatencyMetrics();
    const gate = new Gate();
    await produceForDuration(p, "topic", 1, 64, 2, 0.05, m, gate);
    await settle(p);
    expect(m.acked).toBe(0);
    expect(m.produced).toBe(0);
    expect(m.summary().ack_latency_ns.count).toBe(0);
  });

  it("gate opened mid-run records only post-gate samples", async () => {
    const p = new FakeProducer();
    const m = new LatencyMetrics();
    const gate = new Gate();
    setTimeout(() => {
      gate.startNs = process.hrtime.bigint();
    }, 30);
    await produceForDuration(p, "topic", 1, 64, 2, 0.08, m, gate);
    await settle(p);
    expect(m.produced).toBeGreaterThan(0);
    expect(m.acked).toBeGreaterThan(0);
    // Production count should be at least roughly the acked count (each ack
    // corresponds to one produced message in the window).
    expect(m.acked).toBeLessThanOrEqual(m.produced + 5);
  });

  it("sync throw releases the semaphore (no deadlock at inFlight=1)", async () => {
    const p = new FakeProducer();
    p.failNextSync = true;
    const m = new LatencyMetrics();
    const gate = new Gate();
    gate.startNs = process.hrtime.bigint();
    await produceForDuration(p, "topic", 1, 64, 1, 0.05, m, gate);
    await settle(p);
    // If the semaphore didn't release on sync-throw, the loop would deadlock
    // and vitest would time out. Reaching this assertion = success.
    expect(m.errors).toBeGreaterThanOrEqual(1);
  });
});
