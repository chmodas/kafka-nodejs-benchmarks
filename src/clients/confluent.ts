// @confluentinc/kafka-javascript adapter, RdKafka.* namespace (the lower-level
// API). The RdKafka surface in 1.9.0 is API-identical to node-rdkafka@3.6.1
// (both wrap librdkafka with the same dispatch shape).

import * as cfk from "@confluentinc/kafka-javascript";
import { makeRdProducer, makeRdConsumer } from "./_rdkafkaShared.ts";
import type { ConsumerClient, ProducerClient } from "./base.ts";

// biome-ignore lint/suspicious/noExplicitAny: external CJS module
const RdKafka = (cfk as any).RdKafka ?? cfk;

export function confluentProducer(): ProducerClient {
  return makeRdProducer(
    "confluent",
    RdKafka.Producer as unknown as new (
      conf: Record<string, unknown>,
      topicConf?: Record<string, unknown>,
    ) => unknown,
  );
}

export function confluentConsumer(): ConsumerClient {
  return makeRdConsumer(
    "confluent",
    RdKafka.KafkaConsumer as unknown as new (
      conf: Record<string, unknown>,
      topicConf?: Record<string, unknown>,
    ) => unknown,
  );
}
