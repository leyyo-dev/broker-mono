# Later phases

- [3][acc] **AWS and Azure against real servers** (2026-11-08): `@leyyo/broker-aws` was last run
  against LocalStack before the `dsr` migration; `localstack/localstack:latest` now asks for an
  account token (`LOCALSTACK_AUTH_TOKEN`), so `my-localstack` does not start. Run its suite with
  `BROKER_AWS_ENDPOINT` (LocalStack with a token, or a real account). `@leyyo/broker-azure` has
  not run against Service Bus or its emulator; run it with `BROKER_AZURE_CONNECTION_STRING`. Their
  replay (`isKept`: the SQS queue and the `dead-letters` subscription of `<topic>.dlq`, 2026-11-12)
  has not run on a server either.

## From the notes (user, 2026-11-17)

- [5][mid] **Stop running handlers on shutdown**: `close()` aborts only the waits between tries
  (`base/src/base.ts` near 742), not the running try; the aws batch loop (`aws/src/aws.ts` near 563)
  handles the rest of a batch without a stop check. A drain waits for the full handler timeout
  (audit 3, g3 M3).
- [6][low] The replay timer (`base/src/base.ts` near 948) overwrites a timer `onAssigned` → `idle()`
  may have set, so a replay can end early (audit 3, L6).

## From the NestJS comparison (user, 2026-11-22)

- [8][mid] Make the Kafka producer idempotent and the consumer concurrent per partition: the
  producer is created without `idempotent: true` (`workspaces/kafka/src/kafka.ts` near 154), so
  retries may duplicate or reorder within a partition, against the per-record order of the outbox;
  `consumer.run({ eachMessage })` (near 319) handles one message at a time across all partitions,
  and a retry holds the line.
- [9][low] Add a consumer inbox: a dedup table per handler keyed by message id, so handlers need
  not be idempotent on their own (`base.ts` near 70 asks them to be).

## Open standards (user, 2026-11-22)

- [10][mid] Add a **CloudEvents** mode to the broker (CNCF CloudEvents 1.0): the binary and the
  structured mode on Kafka, AMQP, NATS and MQTT, `ce-type` from the event's FQN, `ce-source` from the
  service, `ce-id` from the outbox id, `ce-dataschema` with the data version; consumers read both
  Leyyo's own envelope and CloudEvents. The AsyncAPI documents of leyyo/doc-mono name the
  binding. The HTTP side (event triggers) is leyyo/server-mono [36].
- [11][low] Check payloads against a **schema registry** (Confluent Schema Registry, Apicurio, AWS
  Glue): Avro, Protobuf or JSON Schema, the schema id in the message, the schema registered from
  the event's DTO at startup or by `leyyo-build`, compatibility checked before a deploy.
