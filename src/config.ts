// Workload and benchmark configuration.
//
// The configurations enumerated here are the parity reference: every client
// adapter maps these settings to its native option names.

export type Acks = 0 | 1 | "all";
export type Compression = "none" | "lz4" | "zstd" | "snappy" | "gzip";
export type BenchKind =
  | "latency"
  | "throughput"
  | "consumer-throughput"
  | "fetch-latency"
  | "rebalance";

export interface ProducerConfig {
  readonly acks: Acks;
  readonly lingerMs: number;
  readonly batchSizeBytes: number;
  readonly compression: Compression;
  readonly enableIdempotence: boolean;
  readonly maxInFlightRequestsPerConnection: number;
  readonly requestTimeoutMs: number;
  readonly deliveryTimeoutMs: number;
}

export interface ConsumerConfig {
  readonly groupId: string;
  readonly fetchMinBytes: number;
  readonly fetchMaxWaitMs: number;
  readonly autoOffsetReset: "earliest" | "latest";
  readonly enableAutoCommit: boolean;
  readonly maxPollRecords: number;
}

export interface Workload {
  readonly name: string;
  readonly kind: BenchKind;
  readonly messageSizeBytes: number;
  readonly partitions: number;
  // 1, 8, 64 for latency runs; ignored for throughput-saturated runs.
  readonly inFlight: number;
  readonly durationSeconds: number;
  readonly producer: ProducerConfig;
  readonly consumer: ConsumerConfig;
  readonly targetMsgsPerSec: number | null;
  readonly notes: string;
}

const DEFAULT_PRODUCER: ProducerConfig = {
  acks: 1,
  lingerMs: 0,
  batchSizeBytes: 1,
  compression: "none",
  enableIdempotence: false,
  maxInFlightRequestsPerConnection: 5,
  requestTimeoutMs: 30_000,
  deliveryTimeoutMs: 60_000,
};

const DEFAULT_CONSUMER: ConsumerConfig = {
  groupId: "bench-consumer",
  fetchMinBytes: 1,
  fetchMaxWaitMs: 500,
  autoOffsetReset: "earliest",
  enableAutoCommit: false,
  maxPollRecords: 500,
};

// ---------------------------------------------------------------------------
// Matrix definitions
// ---------------------------------------------------------------------------

const MESSAGE_SIZES = [64, 1024, 10240] as const;
const LATENCY_IN_FLIGHTS = [1, 8, 64] as const;
const LATENCY_ACKS: readonly Acks[] = [0, 1];
const LATENCY_COMPRESSIONS: readonly Compression[] = ["none", "lz4"];
const LATENCY_IDEMPOTENCE = [false, true] as const;

function latencyWorkloads(): Workload[] {
  // Idempotent producers use acks=all because both librdkafka and kafka-python
  // enforce that internally for idempotence. On a single-broker cluster (ISR=1)
  // acks=all is identical to acks=1 in latency terms. To avoid matrix cells
  // that look like they vary acks while actually pinning it to "all" via
  // idempotence, we enumerate idempotent cells once and embed the effective
  // acks in the workload name.
  const out: Workload[] = [];
  for (const size of MESSAGE_SIZES) {
    for (const acks of LATENCY_ACKS) {
      for (const comp of LATENCY_COMPRESSIONS) {
        for (const idem of LATENCY_IDEMPOTENCE) {
          if (idem && acks === 0) continue;
          for (const inFlight of LATENCY_IN_FLIGHTS) {
            const maxInflight = idem ? 5 : Math.max(inFlight, 5);
            const effectiveAcks: Acks = idem ? "all" : acks;
            const producer: ProducerConfig = {
              ...DEFAULT_PRODUCER,
              acks: effectiveAcks,
              lingerMs: 0,
              batchSizeBytes: 1,
              compression: comp,
              enableIdempotence: idem,
              maxInFlightRequestsPerConnection: maxInflight,
            };
            const name = `lat_sz${size}_acks${effectiveAcks}_${comp}_idem${idem ? 1 : 0}_inflight${inFlight}`;
            out.push({
              name,
              kind: "latency",
              messageSizeBytes: size,
              partitions: 1,
              inFlight,
              durationSeconds: 60,
              producer,
              consumer: DEFAULT_CONSUMER,
              targetMsgsPerSec: null,
              notes: "",
            });
          }
        }
      }
    }
  }
  return out;
}

function throughputWorkloads(): Workload[] {
  const out: Workload[] = [];
  for (const size of [1024, 10240] as const) {
    for (const comp of ["none", "lz4", "zstd"] as const) {
      for (const partitions of [1, 4, 16] as const) {
        for (const idem of [false, true] as const) {
          const producer: ProducerConfig = {
            ...DEFAULT_PRODUCER,
            acks: idem ? "all" : 1,
            lingerMs: 5,
            batchSizeBytes: 64 * 1024,
            compression: comp,
            enableIdempotence: idem,
            maxInFlightRequestsPerConnection: idem ? 5 : 64,
          };
          const name = `thr_sz${size}_${comp}_p${partitions}_idem${idem ? 1 : 0}`;
          out.push({
            name,
            kind: "throughput",
            messageSizeBytes: size,
            partitions,
            inFlight: 64,
            durationSeconds: 60,
            producer,
            consumer: DEFAULT_CONSUMER,
            targetMsgsPerSec: null,
            notes: "",
          });
        }
      }
    }
  }
  return out;
}

function consumerWorkloads(): Workload[] {
  const out: Workload[] = [];
  for (const size of [1024, 10240] as const) {
    out.push({
      name: `cons_thr_sz${size}`,
      kind: "consumer-throughput",
      messageSizeBytes: size,
      partitions: 4,
      inFlight: 64,
      durationSeconds: 60,
      producer: {
        ...DEFAULT_PRODUCER,
        acks: 1,
        lingerMs: 5,
        batchSizeBytes: 64 * 1024,
        compression: "none",
      },
      consumer: { ...DEFAULT_CONSUMER, fetchMinBytes: 1, fetchMaxWaitMs: 500 },
      targetMsgsPerSec: null,
      notes: "Pre-populates topic, then measures consumer drain rate.",
    });
    out.push({
      name: `fetch_lat_sz${size}`,
      kind: "fetch-latency",
      messageSizeBytes: size,
      partitions: 1,
      inFlight: 1,
      durationSeconds: 30,
      producer: { ...DEFAULT_PRODUCER, acks: 1, lingerMs: 0, batchSizeBytes: 1 },
      consumer: { ...DEFAULT_CONSUMER, fetchMinBytes: 1, fetchMaxWaitMs: 500 },
      targetMsgsPerSec: null,
      notes: "Measures poll() to first-message latency on otherwise idle topic.",
    });
  }
  return out;
}

function rebalanceWorkloads(): Workload[] {
  return [
    {
      name: "rebalance_2to1",
      kind: "rebalance",
      messageSizeBytes: 1024,
      partitions: 8,
      inFlight: 1,
      durationSeconds: 60,
      producer: { ...DEFAULT_PRODUCER, acks: 1, lingerMs: 5, batchSizeBytes: 64 * 1024 },
      consumer: DEFAULT_CONSUMER,
      targetMsgsPerSec: null,
      notes: "2-consumer group; kill one mid-run; measure partition reassignment time.",
    },
  ];
}

export function allWorkloads(): Workload[] {
  return [
    ...latencyWorkloads(),
    ...throughputWorkloads(),
    ...consumerWorkloads(),
    ...rebalanceWorkloads(),
  ];
}

let _byName: Map<string, Workload> | null = null;

export function byName(name: string): Workload {
  if (_byName === null) {
    _byName = new Map(allWorkloads().map((w) => [w.name, w]));
  }
  const w = _byName.get(name);
  if (w === undefined) {
    throw new Error(`unknown workload: ${name}`);
  }
  return w;
}

export function workloadsFor(kind: BenchKind): Workload[] {
  return allWorkloads().filter((w) => w.kind === kind);
}
