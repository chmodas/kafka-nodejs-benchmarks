// Promise-based FIFO semaphore. The runner uses this to enforce N-in-flight
// at the producer-dispatch level, independently of the client's native max
// in-flight setting.

export class Semaphore {
  private n: number;
  private readonly waiters: Array<() => void> = [];

  constructor(initial: number) {
    if (initial < 0) throw new Error("Semaphore initial must be >= 0");
    this.n = initial;
  }

  acquire(): Promise<void> {
    if (this.n > 0) {
      this.n--;
      return Promise.resolve();
    }
    return new Promise<void>((resolve) => {
      this.waiters.push(resolve);
    });
  }

  release(): void {
    const w = this.waiters.shift();
    if (w !== undefined) {
      w();
    } else {
      this.n++;
    }
  }

  get available(): number {
    return this.n;
  }

  get pending(): number {
    return this.waiters.length;
  }
}
