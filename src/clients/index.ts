// Adapter factories. Imports are lazy so users only pay the native-module
// load cost for the client they actually run.

import type { ConsumerClient, ProducerClient } from "./base.ts";

export type ClientName = "kafkajs" | "node-rdkafka" | "confluent";

export const CLIENT_NAMES: readonly ClientName[] = ["kafkajs", "node-rdkafka", "confluent"];

export async function makeProducer(name: ClientName): Promise<ProducerClient> {
  if (name === "kafkajs") {
    const m = await import("./kafkajs.ts");
    return new m.KafkajsProducer();
  }
  if (name === "node-rdkafka") {
    const m = await import("./node_rdkafka.ts");
    return m.nodeRdkafkaProducer();
  }
  if (name === "confluent") {
    const m = await import("./confluent.ts");
    return m.confluentProducer();
  }
  throw new Error(`unknown client: ${name}`);
}

export async function makeConsumer(name: ClientName): Promise<ConsumerClient> {
  if (name === "kafkajs") {
    const m = await import("./kafkajs.ts");
    return new m.KafkajsConsumer();
  }
  if (name === "node-rdkafka") {
    const m = await import("./node_rdkafka.ts");
    return m.nodeRdkafkaConsumer();
  }
  if (name === "confluent") {
    const m = await import("./confluent.ts");
    return m.confluentConsumer();
  }
  throw new Error(`unknown client: ${name}`);
}

export type { ConsumerClient, ProducerClient };
