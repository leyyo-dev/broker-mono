# Later phases

- [1][mid] **Replaying dead letters** (phase 3): a command that moves the messages of
  `<topic>.dlq` back to `<topic>`, on every driver; maybe through the leyyo CLI.
- [2][low] **Redpanda** (phase 3): no package of its own; run the Kafka suite against it once and
  say so in the README.
- [3][acc] **AWS and Azure against real servers** (2026-11-08): `@leyyo/broker-aws` was last run
  against LocalStack before the `dsr` migration; `localstack/localstack:latest` now asks for an
  account token (`LOCALSTACK_AUTH_TOKEN`), so `my-localstack` does not start. Run its suite with
  `BROKER_AWS_ENDPOINT` (LocalStack with a token, or a real account). `@leyyo/broker-azure` has
  not run against Service Bus or its emulator; run it with `BROKER_AZURE_CONNECTION_STRING`.
- [4][mid] **Hook transport on real servers** (2026-11-08): `brokerHookTransport` is tested only
  with `BrokerMemory`. On Kafka a reply group joins with a delay, so the first request of a
  channel may miss an answer that comes back very fast; check it against `my-kafka-test` and, if
  it does, start the reply subscription earlier or with `fromBeginning`.
