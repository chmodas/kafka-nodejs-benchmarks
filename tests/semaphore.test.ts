import { describe, it, expect } from "vitest";
import { Semaphore } from "../src/semaphore.ts";

describe("Semaphore", () => {
  it("rejects negative initial counts", () => {
    expect(() => new Semaphore(-1)).toThrow();
  });

  it("acquires synchronously when available", async () => {
    const s = new Semaphore(2);
    await s.acquire();
    await s.acquire();
    expect(s.available).toBe(0);
    expect(s.pending).toBe(0);
  });

  it("blocks when exhausted and resumes in FIFO order on release", async () => {
    const s = new Semaphore(1);
    await s.acquire();
    const order: number[] = [];
    const p1 = s.acquire().then(() => order.push(1));
    const p2 = s.acquire().then(() => order.push(2));
    const p3 = s.acquire().then(() => order.push(3));
    expect(s.pending).toBe(3);
    s.release();
    await p1;
    s.release();
    await p2;
    s.release();
    await p3;
    expect(order).toEqual([1, 2, 3]);
  });

  it("survives a rapid acquire/release storm without leaks", async () => {
    const s = new Semaphore(4);
    const N = 1000;
    const tasks = Array.from({ length: N }, async () => {
      await s.acquire();
      s.release();
    });
    await Promise.all(tasks);
    expect(s.available).toBe(4);
    expect(s.pending).toBe(0);
  });
});
