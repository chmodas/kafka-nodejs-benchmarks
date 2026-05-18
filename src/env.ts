// Environment capture for run_meta.json.

import { execFileSync } from "node:child_process";
import { readFileSync, existsSync } from "node:fs";
import { createRequire } from "node:module";
import os from "node:os";
import path from "node:path";

const requireCjs = createRequire(import.meta.url);

function safeExec(cmd: string, args: readonly string[]): string {
  try {
    return execFileSync(cmd, args, {
      encoding: "utf-8",
      timeout: 5000,
      stdio: ["ignore", "pipe", "ignore"],
    }).trim();
  } catch {
    return "";
  }
}

function safeRead(p: string): string {
  try {
    return readFileSync(p, "utf-8");
  } catch {
    return "";
  }
}

function pkgVersion(packageName: string): string {
  const base = path.resolve(process.cwd(), "node_modules", packageName, "package.json");
  if (!existsSync(base)) return "missing";
  try {
    const pkg = JSON.parse(safeRead(base)) as { version?: string };
    return pkg.version ?? "unknown";
  } catch {
    return "unknown";
  }
}

function dockerImageDigest(image: string): string {
  return safeExec("docker", ["inspect", "--format", "{{index .RepoDigests 0}}", image]);
}

function sysctl(key: string): string {
  return safeExec("sysctl", ["-n", key]);
}

function confluentLibrdkafkaVersion(): string {
  try {
    // biome-ignore lint/suspicious/noExplicitAny: external CJS module
    const cfk = requireCjs("@confluentinc/kafka-javascript") as any;
    return cfk?.RdKafka?.librdkafkaVersion ?? cfk?.librdkafkaVersion ?? "unknown";
  } catch {
    return "missing";
  }
}

function nodeRdkafkaVersion(): string {
  try {
    // biome-ignore lint/suspicious/noExplicitAny: external CJS module
    const nrk = requireCjs("node-rdkafka") as any;
    return nrk?.librdkafkaVersion ?? "unknown";
  } catch {
    return "missing";
  }
}

export interface EnvCapture {
  node: {
    version: string;
    execPath: string;
    arch: string;
    platform: string;
  };
  platform: {
    system: string;
    release: string;
    machine: string;
    cpuCount: number;
    cpuModel: string;
    loadavg: number[];
    totalmem: number;
  };
  ulimit_nofile: string;
  sysctl: Record<string, string>;
  docker: { version: string };
  broker: { image: string; image_digest: string };
  libraries: Record<string, string>;
  librdkafka: { node_rdkafka_version: string; confluent_version: string };
  [extraKey: string]: unknown;
}

export function capture(extra?: Record<string, unknown>): EnvCapture {
  const cpus = os.cpus();
  const info: EnvCapture = {
    node: {
      version: process.version,
      execPath: process.execPath,
      arch: process.arch,
      platform: process.platform,
    },
    platform: {
      system: os.platform(),
      release: os.release(),
      machine: os.machine?.() ?? os.arch(),
      cpuCount: cpus.length,
      cpuModel: cpus[0]?.model ?? "unknown",
      loadavg: os.loadavg(),
      totalmem: os.totalmem(),
    },
    ulimit_nofile: safeExec("sh", ["-c", "ulimit -n"]),
    sysctl: {
      "net.core.rmem_max": sysctl("net.core.rmem_max"),
      "net.core.wmem_max": sysctl("net.core.wmem_max"),
      "net.ipv4.tcp_no_metrics_save": sysctl("net.ipv4.tcp_no_metrics_save"),
    },
    docker: {
      version: safeExec("docker", ["version", "--format", "{{.Server.Version}}"]),
    },
    broker: {
      image: "apache/kafka:3.9.0",
      image_digest: dockerImageDigest("apache/kafka:3.9.0"),
    },
    libraries: {
      kafkajs: pkgVersion("kafkajs"),
      "kafkajs-lz4": pkgVersion("kafkajs-lz4"),
      "@kafkajs/zstd": pkgVersion("@kafkajs/zstd"),
      "node-rdkafka": pkgVersion("node-rdkafka"),
      "@confluentinc/kafka-javascript": pkgVersion("@confluentinc/kafka-javascript"),
      "hdr-histogram-js": pkgVersion("hdr-histogram-js"),
    },
    librdkafka: {
      node_rdkafka_version: nodeRdkafkaVersion(),
      confluent_version: confluentLibrdkafkaVersion(),
    },
  };
  if (extra) {
    for (const [k, v] of Object.entries(extra)) {
      info[k] = v;
    }
  }
  return info;
}
