// Adapter protocols.
//
// The producer adapter is non-blocking: produceAsync returns immediately, and
// the client's own background machinery (delivery callbacks, poll thread,
// promise resolution) invokes onAck. The runner enforces N-in-flight via a
// bounded semaphore *outside* the client. This shape is deliberately fair to
// librdkafka-based clients, designed around produce() + poll() rather than
// serial dispatch.
//
// Each adapter's setup() MUST establish a live broker connection before
// returning. kafkajs is lazy-connect on first send(); librdkafka clients
// connect explicitly. If the pre-warm phase is the first connect for any
// adapter, that adapter is unfairly advantaged.

import type { ConsumerConfig, ProducerConfig } from "../config.ts";

export type OnAck = (ackLatencyNs: bigint, err: Error | null) => void;
export type OnMessage = (key: Buffer, value: Buffer, recvTsNs: bigint) => void;

export interface ProducerClient {
  readonly name: string;
  // MUST connect before returning.
  setup(bootstrap: string, config: ProducerConfig): Promise<void>;
  produceAsync(topic: string, key: Buffer, value: Buffer, produceTsNs: bigint, onAck: OnAck): void;
  drain(timeoutSeconds?: number): Promise<void>;
  close(): Promise<void>;
  // Non-zero indicates the adapter's local queue was full (librdkafka clients only).
  bufferErrorCount: number;
}

export interface ConsumerClient {
  readonly name: string;
  // MUST join the group / subscribe before returning.
  setup(
    bootstrap: string,
    topic: string,
    config: ConsumerConfig,
    partitions: number,
  ): Promise<void>;
  consumeUntil(deadlineNs: bigint, onMessage: OnMessage, stop: AbortSignal): Promise<void>;
  close(): Promise<void>;
}
