// Integration test: produce N messages, consume them, verify count & e2e.
//
// Auto-skips when no broker is reachable at BENCH_BOOTSTRAP (default
// localhost:9092).

import { describe, it, expect } from "vitest";
import { randomUUID } from "node:crypto";

import { CLIENT_NAMES, type ClientName, makeConsumer, makeProducer } from "../src/clients/index.ts";
import * as admin from "../src/admin.ts";
import { generator, parse, stamp } from "../src/workload.ts";
import type { ProducerConfig, ConsumerConfig } from "../src/config.ts";
import { bootstrapAddr, brokerReachableSync } from "./fixtures/bootstrap.ts";

const PRODUCER_CONFIG: ProducerConfig = {
  acks: 1,
  lingerMs: 0,
  batchSizeBytes: 1,
  compression: "none",
  enableIdempotence: false,
  maxInFlightRequestsPerConnection: 5,
  requestTimeoutMs: 30_000,
  deliveryTimeoutMs: 60_000,
};

const CONSUMER_CONFIG: ConsumerConfig = {
  groupId: "bench-it",
  fetchMinBytes: 1,
  fetchMaxWaitMs: 100,
  autoOffsetReset: "earliest",
  enableAutoCommit: false,
  maxPollRecords: 500,
};

const N_MESSAGES = 200;
const brokerUp = brokerReachableSync();

describe.each(CLIENT_NAMES as ClientName[])("client adapter: %s", (clientName) => {
  it.skipIf(!brokerUp)(
    `produces and consumes ${N_MESSAGES} messages with zero errors`,
    async () => {
      const bootstrap = bootstrapAddr();
      const topic = `bench-it-${clientName}-${randomUUID().slice(0, 8)}`;
      const groupId = `${CONSUMER_CONFIG.groupId}-${randomUUID().slice(0, 8)}`;
      await admin.createTopic(bootstrap, topic, 1);

      const producer = await makeProducer(clientName);
      const consumer = await makeConsumer(clientName);

      let acked = 0;
      let errors = 0;
      const received: { sendTsNs: bigint; recvTsNs: bigint; seq: number }[] = [];

      try {
        await producer.setup(bootstrap, PRODUCER_CONFIG);
        await consumer.setup(bootstrap, topic, { ...CONSUMER_CONFIG, groupId }, 1);

        const stop = new AbortController();
        const deadlineNs = process.hrtime.bigint() + 30n * 1_000_000_000n;
        const consumerPromise = consumer
          .consumeUntil(
            deadlineNs,
            (_key, value, recvTsNs) => {
              try {
                const p = parse(value);
                received.push({ sendTsNs: p.sendTsNs, recvTsNs, seq: p.seq });
              } catch {
                // ignore
              }
            },
            stop.signal,
          )
          .catch(() => undefined);

        // Allow consumer to subscribe + join group.
        await new Promise((r) => setTimeout(r, 500));

        for (const msg of generator(0xc0ffee, 256, N_MESSAGES)) {
          const ts = process.hrtime.bigint();
          stamp(msg.value, ts);
          await new Promise<void>((resolve) => {
            producer.produceAsync(topic, msg.key, msg.value, ts, (_lat, err) => {
              if (err !== null) errors++;
              else acked++;
              resolve();
            });
          });
        }
        await producer.drain();

        // Wait up to 10s for all messages to arrive at the consumer.
        const drainDeadline = Date.now() + 10_000;
        while (received.length < N_MESSAGES && Date.now() < drainDeadline) {
          await new Promise((r) => setTimeout(r, 100));
        }
        stop.abort();
        await consumerPromise;
      } finally {
        await producer.close();
        await consumer.close();
        await admin.deleteTopic(bootstrap, topic);
        await admin.deleteConsumerGroup(bootstrap, groupId);
      }

      expect(errors).toBe(0);
      expect(acked).toBe(N_MESSAGES);
      expect(received.length).toBe(N_MESSAGES);
      const seqs = new Set(received.map((r) => r.seq));
      expect(seqs.size).toBe(N_MESSAGES);
    },
    60_000,
  );
});
