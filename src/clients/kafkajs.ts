// kafkajs adapter.
//
// kafkajs runs protocol parsing, CRC, and framing on the JS thread (unlike
// librdkafka clients where this is in C++). This is the dominant fairness
// asymmetry between adapters; we keep callbacks O(1) to avoid amplifying it.
//
// kafkajs lacks linger.ms and batch.size knobs. The runner-level semaphore
// + gate keep the measurement valid.

import { Kafka, CompressionTypes, type Producer, type Consumer } from "kafkajs";
import { createRequire } from "node:module";

import type { ConsumerConfig, ProducerConfig, Compression } from "../config.ts";
import type { ConsumerClient, OnAck, OnMessage, ProducerClient } from "./base.ts";

// Register codec plugins exactly once at module load. kafkajs-lz4 exports a
// class whose .codec is a factory; @kafkajs/zstd exports a factory of factories.
// CJS modules with .d.ts that use `export default` don't interop cleanly under
// module: NodeNext, so we createRequire them.
const requireCjs = createRequire(import.meta.url);
// biome-ignore lint/suspicious/noExplicitAny: external CJS module shapes
const kafkajsCjs = requireCjs("kafkajs") as any;
// biome-ignore lint/suspicious/noExplicitAny: external CJS module shapes
const LZ4Codec = requireCjs("kafkajs-lz4") as any;
// biome-ignore lint/suspicious/noExplicitAny: external CJS module shapes
const zstdFactory = requireCjs("@kafkajs/zstd") as any;

const LZ4Class = LZ4Codec.default ?? LZ4Codec;
const ZstdFn = zstdFactory.default ?? zstdFactory;

kafkajsCjs.CompressionCodecs[CompressionTypes.LZ4] = new LZ4Class().codec;
kafkajsCjs.CompressionCodecs[CompressionTypes.ZSTD] = ZstdFn();

const COMPRESSION_MAP: Record<Compression, CompressionTypes> = {
  none: CompressionTypes.None,
  gzip: CompressionTypes.GZIP,
  snappy: CompressionTypes.Snappy,
  lz4: CompressionTypes.LZ4,
  zstd: CompressionTypes.ZSTD,
};

function acksToNumber(acks: ProducerConfig["acks"]): number {
  if (acks === "all") return -1;
  return acks;
}

export class KafkajsProducer implements ProducerClient {
  readonly name = "kafkajs";
  bufferErrorCount = 0;
  private kafka: Kafka | null = null;
  private producer: Producer | null = null;
  private acksValue = -1;
  private compression: CompressionTypes = CompressionTypes.None;
  // Outstanding send() promises that haven't settled yet. drain() blocks until
  // this drops to 0 – required because produceForDuration exits on deadline
  // with up-to-inFlight sends still pending, and kafkajs has no native flush.
  private outstanding = 0;
  private drainWaiters: Array<() => void> = [];

  async setup(bootstrap: string, config: ProducerConfig): Promise<void> {
    this.kafka = new Kafka({ clientId: "bench-kafkajs", brokers: [bootstrap] });
    this.producer = this.kafka.producer({
      allowAutoTopicCreation: false,
      idempotent: config.enableIdempotence,
      transactionTimeout: config.requestTimeoutMs,
      maxInFlightRequests: config.maxInFlightRequestsPerConnection,
    });
    this.acksValue = acksToNumber(config.acks);
    this.compression = COMPRESSION_MAP[config.compression];
    await this.producer.connect();
  }

  produceAsync(topic: string, key: Buffer, value: Buffer, produceTsNs: bigint, onAck: OnAck): void {
    const p = this.producer;
    if (p === null) {
      onAck(0n, new Error("producer not initialised"));
      return;
    }
    this.outstanding++;
    p.send({
      topic,
      acks: this.acksValue,
      compression: this.compression,
      messages: [{ key, value }],
    }).then(
      () => {
        onAck(process.hrtime.bigint() - produceTsNs, null);
        this.settleOne();
      },
      (err: Error) => {
        onAck(process.hrtime.bigint() - produceTsNs, err);
        this.settleOne();
      },
    );
  }

  private settleOne(): void {
    this.outstanding--;
    if (this.outstanding === 0 && this.drainWaiters.length > 0) {
      const waiters = this.drainWaiters;
      this.drainWaiters = [];
      for (const w of waiters) w();
    }
  }

  async drain(timeoutSeconds = 30): Promise<void> {
    if (this.outstanding === 0) return;
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => {
        reject(new Error(`kafkajs drain timeout (${this.outstanding} outstanding)`));
      }, timeoutSeconds * 1000);
      this.drainWaiters.push(() => {
        clearTimeout(timer);
        resolve();
      });
    });
  }

  async close(): Promise<void> {
    if (this.producer !== null) {
      try {
        await this.producer.disconnect();
      } catch {
        // Best-effort close; runner clean-up must not throw.
      }
      this.producer = null;
    }
    this.kafka = null;
  }
}

export class KafkajsConsumer implements ConsumerClient {
  readonly name = "kafkajs";
  private kafka: Kafka | null = null;
  private consumer: Consumer | null = null;

  async setup(
    bootstrap: string,
    topic: string,
    config: ConsumerConfig,
    _partitions: number,
  ): Promise<void> {
    this.kafka = new Kafka({ clientId: "bench-kafkajs-consumer", brokers: [bootstrap] });
    this.consumer = this.kafka.consumer({
      groupId: config.groupId,
      maxWaitTimeInMs: config.fetchMaxWaitMs,
      minBytes: config.fetchMinBytes,
    });
    await this.consumer.connect();
    await this.consumer.subscribe({
      topic,
      fromBeginning: config.autoOffsetReset === "earliest",
    });
  }

  async consumeUntil(deadlineNs: bigint, onMessage: OnMessage, stop: AbortSignal): Promise<void> {
    const c = this.consumer;
    if (c === null) throw new Error("consumer not initialised");

    // Start the run loop with eachMessage; it dispatches messages off
    // kafkajs's internal fetcher. We just record recv-ts and forward.
    await c.run({
      autoCommit: false,
      eachMessage: async ({ message }) => {
        const recvTsNs = process.hrtime.bigint();
        const key = message.key ?? Buffer.alloc(0);
        const value = message.value ?? Buffer.alloc(0);
        onMessage(key, value, recvTsNs);
      },
    });

    // run() returns once kafkajs is set up; consumption is driven by an
    // internal background fetcher. Wait until either the deadline passes or
    // the abort signal fires, then STOP the runner before returning. Without
    // c.stop() here, eachMessage keeps firing after consumeUntil resolves,
    // bleeding messages into metrics after the gate is closed.
    await new Promise<void>((resolve) => {
      let settled = false;
      const finish = () => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        stop.removeEventListener("abort", finish);
        resolve();
      };
      const remainingNs = deadlineNs - process.hrtime.bigint();
      const remainingMs = remainingNs > 0n ? Math.max(1, Number(remainingNs / 1_000_000n)) : 1;
      const timer = setTimeout(finish, remainingMs);
      timer.unref();
      stop.addEventListener("abort", finish, { once: true });
    });

    try {
      await c.stop();
    } catch {
      // best-effort; close() will retry
    }
  }

  async close(): Promise<void> {
    if (this.consumer !== null) {
      try {
        // consumer.stop() may already have been called in consumeUntil; calling
        // it again is safe and idempotent in kafkajs 2.x.
        await this.consumer.stop();
        await this.consumer.disconnect();
      } catch {
        // Best-effort close.
      }
      this.consumer = null;
    }
    this.kafka = null;
  }
}
