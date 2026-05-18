// Shared adapter implementation for the two librdkafka-based clients:
// node-rdkafka and @confluentinc/kafka-javascript (RdKafka namespace). The two
// expose identical APIs at this layer; the only difference is which package
// provides the Producer/KafkaConsumer constructors.
//
// Latency-critical bits:
// - setPollInterval(1) gives a 1 ms upper bound on delivery-callback dispatch
//   jitter.
// - The opaque is { produceTsNs, onAck } per message.
// - ERR__QUEUE_FULL (-184) is once-then-error; non-zero bufferErrorCount in
//   summary.json indicates the local queue was the bottleneck.

import type { ConsumerConfig, ProducerConfig, Compression } from "../config.ts";
import type { ConsumerClient, OnAck, OnMessage, ProducerClient } from "./base.ts";

export const ERR_QUEUE_FULL = -184;

// We accept the producer/consumer constructors as runtime values typed loosely
// because node-rdkafka and @confluentinc/kafka-javascript ship .d.ts that
// diverge on a few minor properties; this layer wraps both behind a single
// adapter shape.
//
// biome-ignore lint/suspicious/noExplicitAny: external CJS modules with looser typings
type ProducerCtor = new (conf: Record<string, unknown>, topicConf?: Record<string, unknown>) => any;
// biome-ignore lint/suspicious/noExplicitAny: external CJS modules with looser typings
type ConsumerCtor = new (conf: Record<string, unknown>, topicConf?: Record<string, unknown>) => any;

const COMPRESSION_MAP: Record<Compression, string | null> = {
  none: null,
  lz4: "lz4",
  zstd: "zstd",
  snappy: "snappy",
  gzip: "gzip",
};

function producerConf(bootstrap: string, c: ProducerConfig): Record<string, unknown> {
  const conf: Record<string, unknown> = {
    "bootstrap.servers": bootstrap,
    acks: String(c.acks),
    "linger.ms": c.lingerMs,
    "batch.size": c.batchSizeBytes,
    "enable.idempotence": c.enableIdempotence,
    "max.in.flight.requests.per.connection": c.maxInFlightRequestsPerConnection,
    "request.timeout.ms": c.requestTimeoutMs,
    "delivery.timeout.ms": c.deliveryTimeoutMs,
    "socket.nagle.disable": true,
    dr_cb: true,
  };
  const comp = COMPRESSION_MAP[c.compression];
  if (comp !== null) conf["compression.type"] = comp;
  return conf;
}

function consumerConf(bootstrap: string, c: ConsumerConfig): Record<string, unknown> {
  return {
    "bootstrap.servers": bootstrap,
    "group.id": c.groupId,
    "fetch.min.bytes": c.fetchMinBytes,
    "fetch.wait.max.ms": c.fetchMaxWaitMs,
    "enable.auto.commit": c.enableAutoCommit,
    "socket.nagle.disable": true,
  };
}

export function makeRdProducer(name: string, ProducerCls: ProducerCtor): ProducerClient {
  // biome-ignore lint/suspicious/noExplicitAny: see ProducerCtor note
  let producer: any = null;
  const adapter: ProducerClient & { _set(p: unknown): void } = {
    name,
    bufferErrorCount: 0,

    async setup(bootstrap: string, config: ProducerConfig): Promise<void> {
      producer = new ProducerCls(producerConf(bootstrap, config));
      // Wire delivery reports once; opaque carries the produce-ts and onAck.
      producer.on(
        "delivery-report",
        (err: Error | null, report: { opaque?: { produceTsNs: bigint; onAck: OnAck } }) => {
          const opaque = report.opaque;
          if (opaque === undefined) return;
          opaque.onAck(process.hrtime.bigint() - opaque.produceTsNs, err);
        },
      );
      await new Promise<void>((resolve, reject) => {
        const p = producer;
        const onReady = () => {
          p.removeListener("event.error", onErr);
          clearTimeout(timer);
          resolve();
        };
        const onErr = (e: Error) => {
          p.removeListener("ready", onReady);
          clearTimeout(timer);
          reject(e);
        };
        const timer = setTimeout(() => {
          p.removeListener("ready", onReady);
          p.removeListener("event.error", onErr);
          reject(new Error("librdkafka producer connect timeout"));
        }, 30_000);
        p.once("ready", onReady);
        p.once("event.error", onErr);
        p.connect();
      });
      // Polling strategy:
      //   - @confluentinc/kafka-javascript exposes setPollInBackground(true),
      //     which runs the poll on a librdkafka C++ background thread. No JS
      //     event-loop scheduler jitter, no fixed floor.
      //   - node-rdkafka@3.6.1 does not expose it, so we fall back to
      //     setPollInterval(1) – a documented ~1 ms scheduler-jitter floor.
      // Feature-detect so each client runs at its best-available configuration.
      if (typeof producer.setPollInBackground === "function") {
        producer.setPollInBackground(true);
      } else {
        producer.setPollInterval(1);
      }
    },

    produceAsync(
      topic: string,
      key: Buffer,
      value: Buffer,
      produceTsNs: bigint,
      onAck: OnAck,
    ): void {
      if (producer === null) {
        onAck(0n, new Error("producer not initialised"));
        return;
      }
      const opaque = { produceTsNs, onAck };
      try {
        producer.produce(topic, null, value, key, null, opaque);
      } catch (e) {
        // ERR__QUEUE_FULL: local librdkafka queue is full. Poll once and retry;
        // the runner's semaphore should prevent this – non-zero count means the
        // adapter's local queue is the bottleneck.
        // biome-ignore lint/suspicious/noExplicitAny: LibrdKafkaError has loose typing
        const code = (e as any)?.code as number | undefined;
        if (code === ERR_QUEUE_FULL) {
          adapter.bufferErrorCount++;
          try {
            producer.poll();
            producer.produce(topic, null, value, key, null, opaque);
            return;
          } catch (e2) {
            onAck(process.hrtime.bigint() - produceTsNs, e2 as Error);
            return;
          }
        }
        onAck(process.hrtime.bigint() - produceTsNs, e as Error);
      }
    },

    async drain(timeoutSeconds = 30): Promise<void> {
      if (producer === null) return;
      await new Promise<void>((resolve, reject) => {
        producer.flush(Math.floor(timeoutSeconds * 1000), (err: Error | null) => {
          if (err) reject(err);
          else resolve();
        });
      });
    },

    async close(): Promise<void> {
      if (producer === null) return;
      await new Promise<void>((resolve) => {
        try {
          producer.disconnect(() => resolve());
        } catch {
          resolve();
        }
      });
      producer = null;
    },

    _set(p: unknown): void {
      producer = p;
    },
  };
  return adapter;
}

export function makeRdConsumer(name: string, ConsumerCls: ConsumerCtor): ConsumerClient {
  // biome-ignore lint/suspicious/noExplicitAny: see ConsumerCtor note
  let consumer: any = null;

  return {
    name,

    async setup(
      bootstrap: string,
      topic: string,
      config: ConsumerConfig,
      _partitions: number,
    ): Promise<void> {
      consumer = new ConsumerCls(consumerConf(bootstrap, config), {
        "auto.offset.reset": config.autoOffsetReset,
      });
      await new Promise<void>((resolve, reject) => {
        const c = consumer;
        const onReady = () => {
          c.removeListener("event.error", onErr);
          clearTimeout(timer);
          resolve();
        };
        const onErr = (e: Error) => {
          c.removeListener("ready", onReady);
          clearTimeout(timer);
          reject(e);
        };
        const timer = setTimeout(() => {
          c.removeListener("ready", onReady);
          c.removeListener("event.error", onErr);
          reject(new Error("librdkafka consumer connect timeout"));
        }, 30_000);
        c.once("ready", onReady);
        c.once("event.error", onErr);
        c.connect();
      });
      // Default consume-timeout for the batch API is 1000 ms in node-rdkafka,
      // which inflates e2e numbers at low produce rates (the consumer waits
      // 1 s for a full batch even when a single message is already available).
      // By setting the timeout low and asking for one message at a time below,
      // we can get a tighter measurement.
      consumer.setDefaultConsumeTimeout(50);
      consumer.subscribe([topic]);
    },

    async consumeUntil(deadlineNs: bigint, onMessage: OnMessage, stop: AbortSignal): Promise<void> {
      const c = consumer;
      if (c === null) throw new Error("consumer not initialised");
      // Returns as soon as a message is available – recv-ts is captured at
      // the moment the callback fires, giving the tightest e2e measurement
      // librdkafka can offer without switching to stream mode.
      while (process.hrtime.bigint() < deadlineNs && !stop.aborted) {
        const messages = await new Promise<unknown[]>((resolve) => {
          c.consume(1, (err: Error | null, msgs: unknown[] | undefined) => {
            if (err || !msgs) resolve([]);
            else resolve(msgs);
          });
        });
        const recvTsNs = process.hrtime.bigint();
        for (const m of messages) {
          // biome-ignore lint/suspicious/noExplicitAny: librdkafka message shape
          const msg = m as { key?: Buffer | null; value?: Buffer | null };
          const key = msg.key ?? Buffer.alloc(0);
          const value = msg.value ?? Buffer.alloc(0);
          onMessage(key, value, recvTsNs);
        }
      }
    },

    async close(): Promise<void> {
      if (consumer === null) return;
      await new Promise<void>((resolve) => {
        try {
          consumer.disconnect(() => resolve());
        } catch {
          resolve();
        }
      });
      consumer = null;
    },
  };
}
