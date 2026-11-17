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
