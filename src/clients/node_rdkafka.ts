// node-rdkafka adapter. CJS module; default-import-then-destructure under ESM
// with verbatimModuleSyntax: true.

import nrk from "node-rdkafka";
import { makeRdProducer, makeRdConsumer } from "./_rdkafkaShared.ts";
import type { ConsumerClient, ProducerClient } from "./base.ts";

export function nodeRdkafkaProducer(): ProducerClient {
  return makeRdProducer(
    "node-rdkafka",
    nrk.Producer as unknown as new (
      conf: Record<string, unknown>,
      topicConf?: Record<string, unknown>,
    ) => unknown,
  );
}

export function nodeRdkafkaConsumer(): ConsumerClient {
  return makeRdConsumer(
    "node-rdkafka",
    nrk.KafkaConsumer as unknown as new (
      conf: Record<string, unknown>,
      topicConf?: Record<string, unknown>,
    ) => unknown,
  );
}
