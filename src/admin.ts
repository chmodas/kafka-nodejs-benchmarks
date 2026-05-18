// Topic / consumer-group lifecycle via node-rdkafka's AdminClient.
//
// Out-of-band relative to whichever client is being benchmarked, so the choice
// of admin library has no fairness implication. When node-rdkafka is the
// client under test, this AdminClient is a separate librdkafka handle –
// admin ops run strictly outside the measurement window (create before
// pre-warm, delete after record window closes).
//
// node-rdkafka is loaded lazily via createRequire so a missing/broken native
// build surfaces only when admin ops are actually called (rather than at
// module-load, which would block kafkajs-only test paths).

import { createRequire } from "node:module";

const requireCjs = createRequire(import.meta.url);

const GROUP_ID_NOT_FOUND = 69;

// biome-ignore lint/suspicious/noExplicitAny: lazy-loaded CJS module
let cachedAdminClient: any = null;

// biome-ignore lint/suspicious/noExplicitAny: dynamic shape
function getAdminClientCtor(): any {
  if (cachedAdminClient !== null) return cachedAdminClient;
  // biome-ignore lint/suspicious/noExplicitAny: dynamic shape
  const nrk = requireCjs("node-rdkafka") as any;
  cachedAdminClient = nrk.AdminClient;
  return cachedAdminClient;
}

// biome-ignore lint/suspicious/noExplicitAny: dynamic shape
function newAdmin(bootstrap: string): any {
  return getAdminClientCtor().create({ "bootstrap.servers": bootstrap });
}

export async function createTopic(
  bootstrap: string,
  name: string,
  partitions: number,
  replicationFactor = 1,
): Promise<void> {
  const admin = newAdmin(bootstrap);
  try {
    await new Promise<void>((resolve, reject) => {
      admin.createTopic(
        { topic: name, num_partitions: partitions, replication_factor: replicationFactor },
        30_000,
        (err: Error | null) => {
          if (err) reject(err);
          else resolve();
        },
      );
    });
  } finally {
    try {
      admin.disconnect();
    } catch {
      // best-effort
    }
  }
}

export async function deleteTopic(bootstrap: string, name: string): Promise<void> {
  const admin = newAdmin(bootstrap);
  try {
    await new Promise<void>((resolve) => {
      admin.deleteTopic(name, 30_000, (err: Error | null) => {
        if (err) {
          // eslint-disable-next-line no-console
          console.warn(`deleteTopic(${name}) failed: ${String(err)}`);
        }
        resolve();
      });
    });
  } finally {
    try {
      admin.disconnect();
    } catch {
      // best-effort
    }
  }
}

export async function deleteConsumerGroup(bootstrap: string, groupId: string): Promise<void> {
  const admin = newAdmin(bootstrap);
  try {
    await new Promise<void>((resolve) => {
      // Older node-rdkafka exposes deleteGroup; newer also has deleteGroups.
      const fn = admin.deleteGroup ?? admin.deleteGroups;
      if (typeof fn !== "function") {
        resolve();
        return;
      }
      // biome-ignore lint/suspicious/noExplicitAny: dynamic shape
      fn.call(admin, groupId, 15_000, (err: any) => {
        if (err) {
          const code = (err as { code?: number })?.code;
          if (code === GROUP_ID_NOT_FOUND) {
            resolve();
            return;
          }
          // eslint-disable-next-line no-console
          console.warn(`deleteConsumerGroup(${groupId}) failed: ${String(err)}`);
        }
        resolve();
      });
    });
  } finally {
    try {
      admin.disconnect();
    } catch {
      // best-effort
    }
  }
}
