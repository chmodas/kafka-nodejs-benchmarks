// Benchmark runner.
//
// One invocation = one (client × workload × repeat-count) sweep against an
// existing broker. Writes results to <out>/<client>/<workload>/repeat_<i>/.
//
// Phase model per repeat:
//
//   1. Pre-warm (PRE_WARM_SECONDS)        – broker handler / epoll / page-cache
//                                            warmup.
//   2. Discard  (10% of duration, min 1s) – measurement-window warmup; adapter
//                                            connections are warm but JIT and
//                                            steady-state effects need a moment.
//   3. Record   (remaining 90% of duration) – the actual measurement window.
//
// The consumer runs continuously across all three phases (so its group join
// doesn't show up as cold-start in the record window). Both ack and e2e
// metrics are gated by the produce-timestamp embedded in the message: messages
// produced before the record window starts are not recorded.

import { randomUUID } from "node:crypto";
import { mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { parseArgs } from "node:util";

import * as admin from "./admin.ts";
import { type ClientName, CLIENT_NAMES, makeConsumer, makeProducer } from "./clients/index.ts";
import { byName } from "./config.ts";
import type { Workload } from "./config.ts";
import { capture as captureEnv } from "./env.ts";
import {
  LatencyMetrics,
  ResourceSampler,
  writeHistogram,
  type MetricsSummary,
  type ResourceSummary,
} from "./metrics.ts";
import { Semaphore } from "./semaphore.ts";
import { generator as msgGen, parse as parseMsg, stamp } from "./workload.ts";

const PRE_WARM_SECONDS = 10;
const DISCARD_FRACTION = 0.1;
const MIN_DISCARD_SECONDS = 1.0;
const INTER_REPEAT_SLEEP_MS = 2000;
const NS_PER_SEC = 1_000_000_000n;

class StartGate {
  startNs: bigint = 0n;
  isOpen(): boolean {
    return this.startNs > 0n;
  }
}

interface RunnerProducer {
  produceAsync: (
    topic: string,
    key: Buffer,
    value: Buffer,
    produceTsNs: bigint,
    onAck: (ackLatencyNs: bigint, err: Error | null) => void,
  ) => void;
}

async function preciseSleepUntil(targetNs: bigint): Promise<void> {
  const delta = targetNs - process.hrtime.bigint();
  if (delta <= 0n) return;
  // For sleeps > 2ms use setTimeout (millisecond resolution). For shorter
  // waits, busy-spin so sub-ms pacing actually works – `await sleep(0)` only
  // yields a microtask, which doesn't reliably pause for the target duration.
  if (delta > 2_000_000n) {
    await sleep(Number((delta - 1_000_000n) / 1_000_000n));
  }
  while (process.hrtime.bigint() < targetNs) {
    // spin
  }
}

export async function produceForDuration(
  producer: RunnerProducer,
  topic: string,
  seed: number,
  size: number,
  inFlight: number,
  durationSeconds: number,
  metrics: LatencyMetrics,
  gate: StartGate,
  targetRate: number | null = null,
): Promise<void> {
  const sem = new Semaphore(inFlight);
  const deadlineNs = process.hrtime.bigint() + BigInt(Math.floor(durationSeconds * 1e9));
  const interval = targetRate ? 1_000_000_000n / BigInt(targetRate) : 0n;
  let nextSendNs = process.hrtime.bigint();

  for (const msg of msgGen(seed, size)) {
    if (process.hrtime.bigint() >= deadlineNs) break;
    if (interval > 0n) {
      // Use hybrid sleep+spin so sub-ms pacing intervals (target rates above
      // ~1000 msgs/s) don't collapse to "as fast as possible".
      await preciseSleepUntil(nextSendNs);
      nextSendNs += interval;
    }
    await sem.acquire();
    const ts = process.hrtime.bigint();
    stamp(msg.value, ts);
    if (gate.isOpen() && ts >= gate.startNs) {
      metrics.produced++;
    }
    try {
      producer.produceAsync(topic, msg.key, msg.value, ts, (latencyNs, err) => {
        sem.release();
        if (err !== null) {
          metrics.errors++;
          return;
        }
        if (gate.isOpen() && ts >= gate.startNs) {
          // Number() cast at the recording boundary; safe within [1000, 6e10] ns
          // – well below 2^53.
          metrics.recordAck(Number(latencyNs));
        }
      });
    } catch (e) {
      sem.release();
      metrics.errors++;
      // Surface unexpected synchronous throws to stderr without aborting the run.
      // eslint-disable-next-line no-console
      console.warn(`produce sync-throw: ${String(e)}`);
    }
  }
}

interface Summary {
  client: string;
  workload: string;
  kind: string;
  seed: number;
  topic: string;
  elapsed_seconds: number;
  discard_seconds: number;
  record_seconds: number;
  msgs_per_sec: number;
  metrics: MetricsSummary;
  resource: ResourceSummary;
  consumer_group_id: string;
  buffer_error_count: number;
  // Non-null indicates the consumer's consumeUntil rejected. The histograms
  // recorded so far are valid but consumed < acked likely reflects consumer
  // death rather than slow delivery. Python `bench.reporting` ignores this
  // field; downstream Node tooling can surface it as a warning.
  consumer_error: string | null;
}

async function runOneRepeat(
  clientName: ClientName,
  bootstrap: string,
  workload: Workload,
  seed: number,
  outDir: string,
): Promise<Summary> {
  mkdirSync(outDir, { recursive: true });
  const topic = `bench-${workload.name}-${randomUUID().slice(0, 8)}`;
  await admin.createTopic(bootstrap, topic, workload.partitions);

  const metrics = new LatencyMetrics();
  const sampler = new ResourceSampler(100);
  const producer = await makeProducer(clientName);
  const gate = new StartGate();

  const groupId = `${workload.consumer.groupId}-${randomUUID().slice(0, 8)}`;
  const consumerConfig = { ...workload.consumer, groupId };

  const discardSeconds = Math.max(MIN_DISCARD_SECONDS, workload.durationSeconds * DISCARD_FRACTION);
  const recordSeconds = Math.max(1.0, workload.durationSeconds - discardSeconds);

  let consumer: Awaited<ReturnType<typeof makeConsumer>> | null = null;
  let consumerPromise: Promise<void> | null = null;
  let consumerError: string | null = null;
  const stopController = new AbortController();

  try {
    await producer.setup(bootstrap, workload.producer);

    const runConsumer = workload.kind === "latency" || workload.kind === "throughput";
    if (runConsumer) {
      consumer = await makeConsumer(clientName);
      await consumer.setup(bootstrap, topic, consumerConfig, workload.partitions);
      const deadlineNs =
        process.hrtime.bigint() +
        BigInt(Math.floor((PRE_WARM_SECONDS + discardSeconds + recordSeconds + 10) * 1e9));
      const c = consumer;
      consumerPromise = c
        .consumeUntil(
          deadlineNs,
          (_key, value, recvTsNs) => {
            let parsed: { sendTsNs: bigint; seq: number };
            try {
              parsed = parseMsg(value);
            } catch {
              return;
            }
            const { sendTsNs } = parsed;
            if (!gate.isOpen() || sendTsNs < gate.startNs || sendTsNs <= 0n) return;
            metrics.recordE2e(Number(recvTsNs - sendTsNs));
          },
          stopController.signal,
        )
        .catch((err) => {
          consumerError = String(err);
          // eslint-disable-next-line no-console
          console.warn(`consumer error: ${consumerError}`);
        });
    }

    // Phase 1: pre-warm (gate closed).
    const warmMetrics = new LatencyMetrics();
    await produceForDuration(
      producer,
      topic,
      seed ^ 0xdeadbeef,
      workload.messageSizeBytes,
      workload.inFlight,
      PRE_WARM_SECONDS,
      warmMetrics,
      gate,
    );
    await producer.drain();

    // Phase 2: discard window (gate closed).
    const discardMetrics = new LatencyMetrics();
    await produceForDuration(
      producer,
      topic,
      seed ^ 0xbadf00d,
      workload.messageSizeBytes,
      workload.inFlight,
      discardSeconds,
      discardMetrics,
      gate,
    );
    await producer.drain();

    // Phase 3: record window (gate open).
    gate.startNs = process.hrtime.bigint();
    sampler.start();
    const t0 = process.hrtime.bigint();
    await produceForDuration(
      producer,
      topic,
      seed,
      workload.messageSizeBytes,
      workload.inFlight,
      recordSeconds,
      metrics,
      gate,
      workload.targetMsgsPerSec,
    );
    await producer.drain();
    const elapsedNs = process.hrtime.bigint() - t0;
    const elapsedSec = Number(elapsedNs) / 1e9;

    // Give the consumer a few seconds to drain trailing records before stopping.
    if (consumer !== null) {
      const drainDeadlineNs = process.hrtime.bigint() + 5n * NS_PER_SEC;
      while (metrics.consumed < metrics.acked && process.hrtime.bigint() < drainDeadlineNs) {
        await sleep(50);
      }
      stopController.abort();
      if (consumerPromise !== null) await consumerPromise;
    }

    sampler.stop();

    writeHistogram(metrics.ack, join(outDir, "ack_latency.hgrm.json"));
    writeHistogram(metrics.endToEnd, join(outDir, "e2e_latency.hgrm.json"));

    const summary: Summary = {
      client: clientName,
      workload: workload.name,
      kind: workload.kind,
      seed,
      topic,
      elapsed_seconds: elapsedSec,
      discard_seconds: discardSeconds,
      record_seconds: recordSeconds,
      msgs_per_sec: elapsedSec > 0 ? metrics.acked / elapsedSec : 0,
      metrics: metrics.summary(),
      resource: sampler.summary(),
      consumer_group_id: groupId,
      buffer_error_count: producer.bufferErrorCount,
      consumer_error: consumerError,
    };
    writeFileSync(join(outDir, "summary.json"), JSON.stringify(summary, null, 2));
    return summary;
  } finally {
    sampler.stop();
    stopController.abort();
    try {
      await producer.close();
    } catch {
      // best-effort
    }
    if (consumer !== null) {
      try {
        await consumer.close();
      } catch {
        // best-effort
      }
    }
    await admin.deleteTopic(bootstrap, topic);
    await admin.deleteConsumerGroup(bootstrap, groupId);
  }
}

async function main(): Promise<number> {
  const { values } = parseArgs({
    options: {
      client: { type: "string" },
      workload: { type: "string" },
      bootstrap: { type: "string", default: "localhost:9092" },
      out: { type: "string" },
      repeats: { type: "string", default: "5" },
      "repeat-offset": { type: "string", default: "0" },
      seed: { type: "string", default: String(0xc0ffee) },
      rtt: { type: "string", default: "loopback" },
      duration: { type: "string" },
    },
    strict: true,
    allowPositionals: false,
  });

  if (!values.client || !values.workload || !values.out) {
    throw new Error("--client, --workload, and --out are required");
  }
  if (!CLIENT_NAMES.includes(values.client as ClientName)) {
    throw new Error(`--client must be one of ${CLIENT_NAMES.join(", ")}, got ${values.client}`);
  }

  const clientName = values.client as ClientName;
  let workload = byName(values.workload);
  if (values.duration !== undefined) {
    workload = { ...workload, durationSeconds: Number(values.duration) };
  }
  const repeats = Number(values.repeats);
  const repeatOffset = Number(values["repeat-offset"]);
  const baseSeed = Number(values.seed);

  const outRoot = join(values.out, clientName, workload.name);
  mkdirSync(outRoot, { recursive: true });

  const meta = captureEnv({
    rtt_mode: values.rtt,
    client: clientName,
    workload: workload.name,
    repeats,
    repeat_offset: repeatOffset,
    seed: baseSeed,
    started_at: Date.now() / 1000,
  });
  writeFileSync(join(outRoot, "run_meta.json"), JSON.stringify(meta, null, 2));

  const summaries: Summary[] = [];
  for (let i = 0; i < repeats; i++) {
    const idx = repeatOffset + i;
    const repeatDir = join(outRoot, `repeat_${String(idx).padStart(2, "0")}`);
    const seed = baseSeed + idx;
    // eslint-disable-next-line no-console
    console.log(`[${clientName}] ${workload.name} repeat ${idx} seed=0x${seed.toString(16)}`);
    const summary = await runOneRepeat(clientName, values.bootstrap, workload, seed, repeatDir);
    summaries.push(summary);
    await sleep(INTER_REPEAT_SLEEP_MS);
  }
  writeFileSync(join(outRoot, "summaries.json"), JSON.stringify(summaries, null, 2));
  return 0;
}

if (import.meta.url === `file://${process.argv[1]}`) {
  main().then(
    (code) => process.exit(code),
    (err) => {
      // eslint-disable-next-line no-console
      console.error(err);
      process.exit(1);
    },
  );
}
