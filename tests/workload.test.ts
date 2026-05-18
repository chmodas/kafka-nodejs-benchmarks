import { describe, it, expect } from "vitest";
import { makeMessage, stamp, parse, generator, HEADER_SIZE } from "../src/workload.ts";

describe("workload message format", () => {
  it("rejects sizes below the header", () => {
    expect(() => makeMessage(1, 0, HEADER_SIZE - 1)).toThrow(/sizeBytes must be >=/);
  });

  it("stamps and parses the timestamp + seq round-trip", () => {
    const m = makeMessage(0xc0ffee, 42, 256);
    expect(m.seq).toBe(42);
    expect(m.value.length).toBe(256);
    expect(m.key.length).toBe(4);
    expect(m.key.readUInt32BE(0)).toBe(42);

    const ts = 1_234_567_890_123_456_789n;
    stamp(m.value, ts);
    const parsed = parse(m.value);
    expect(parsed.sendTsNs).toBe(ts);
    expect(parsed.seq).toBe(42);
  });

  it("is deterministic for (seed, seq, size)", () => {
    const a = makeMessage(0xdeadbeef, 7, 128);
    const b = makeMessage(0xdeadbeef, 7, 128);
    expect(Buffer.compare(a.value, b.value)).toBe(0);
  });

  it("differs across seqs", () => {
    const a = makeMessage(1, 0, 128);
    const b = makeMessage(1, 1, 128);
    // bytes 0..7 are zero placeholder in both; seq + filler differ
    expect(Buffer.compare(a.value, b.value)).not.toBe(0);
  });

  it("generator yields monotonically increasing seqs", () => {
    const gen = generator(1, 64, 5);
    const seqs = [...gen].map((m) => m.seq);
    expect(seqs).toEqual([0, 1, 2, 3, 4]);
  });
});
