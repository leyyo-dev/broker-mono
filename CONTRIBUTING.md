# Contributing

Leyyo monorepo of message brokers (the leyyo `mon` rules). The base package `@leyyo/broker` lives in
`workspaces/base`; every driver is `@leyyo/broker-{role}` in `workspaces/{role}`, the inbox
on the records `@leyyo/broker-records` in `workspaces/records`, and the schema registry
`@leyyo/broker-schema-registry` in `workspaces/schema-registry`. The root
`workspaces` field lists them in build order. The developer tools (version, commit, publish,
banner) come from the global leyyo CLI (`npm i -g @leyyo/cli-runner`); nothing a CI runs needs it.
`workspaces.md` lists the drivers planned; `docs/design.md` gathers the decisions and their reasons.

## Dependencies

- `@leyyo/core` comes from the registry (leyyo/common-mono publishes it). It is a peer dependency
  of every package, and a dev dependency for its own tests.
- `@leyyo/broker` is a peer dependency of every driver, linked with `"*"` as a dev dependency.
- The library of a driver is installed by that driver only. A driver loads it with `await import(...)`
  when the broker opens (types with `import type`), so importing the driver loads no library. A
  cloud driver (aws, gcp, azure) re-exports its SDK from its `/sdk` entry
  (`@leyyo/broker-aws/sdk`), never from its main entry.
- The Kafka client is a native module, built for the Node.js that ran `npm install`. After a change
  of the Node.js major its tests fail with `ERR_DLOPEN_FAILED` (`NODE_MODULE_VERSION`): install with
  the Node.js of `.nvmrc`, or run `npm rebuild @confluentinc/kafka-javascript`.
- There is no `broker-contracts` and no `broker-types`.
- Inside this repository packages resolve to their source through the `@leyyo/broker-mono`
  condition (tsconfig `customConditions`, Vitest `resolve.conditions`), in builds to `dist/`.

## Code

The code rules of leyyo/common-mono's `CONTRIBUTING.md` apply here as they are: English, JSDoc on
every export, `.ts` extensions in relative imports, `import type`, full strictness, no `any`,
standard TC39 decorators, `@leyyo/core` imported first.

- Brokers are data sources (the leyyo `dsr` rule), not providers (`prv.6.1`): a driver
  `Broker{Driver}` extends `BrokerBase` and its setup `BrokerSetup` (`.configure(...)`,
  `.native(...)`, `.attach()`); its config `Broker{Driver}Config` (`BROKER_{DRIVER}_*`) is
  on demand. `.attach()` adds the broker to the pool (`brokers.get(name)`, `main` by default), and
  `BrokerHost` opens and closes them with the lifecycle: it reads every broker's config at
  bootstrap, opens a broker with a pulled listener (or an eager one) then, and leaves any other for its
  first publish (`connections.register` / `start` / `ensureOpen` of `@leyyo/core`; `_run` of
  `BrokerBase` opens it). A driver's `static direction` is `mixed` unless it only publishes. Its
  `static defaultEager` is `false` unless it opens nothing real: `BrokerMemory` sets `true`, so it
  opens at bootstrap when neither `eager` nor `BROKER_EAGER` says otherwise.
- A broker attached after the host's bootstrap hook (record-39): the pool tells its own watch
  (`brokers.$leyyo.watch`, the `createAttachWatch` of `@leyyo/core`), the host registers it with `connections` and its
  health check at once and runs the rest of bootstrap for it in the background
  (`_joinLate`: config, `listeners.prepareLate`, `connections.start`, `producers.declare(container,
name)`, the payload check's `prepare`); `connectLate` (`ready`, `verify`) waits for it and
  refuses the listeners and producers whose broker is still missing (`docs/design.md`, decision
  28). Drivers need no code for it.
- No package reads environment variables itself; a broker reads its config section at bootstrap.
- A lazy listener (`listeners.lazy(entry, options)`, broker-309) is declared through `lazyHost` of
  `@leyyo/core` (`handler/lazy-host.ts`), as `scheduler.lazy` is: the consumer subscribes at
  bootstrap with the declared topics and options, the class loads on the first message, and a
  failed load is a failed try (retries, then `<topic>.dlq`). A `@Listener` class stays eager.
  A `@Lazy() @Listener` class (common-1475) keeps its declaration on the class: `prepare` subscribes
  it from its record (`lazyRecords.of('listener')`, `{ options, methods: [{ member, args }] }`)
  through the same path, and compares the loaded class with it (`lazyRecords.verify` of
  `lazyRecords.hostDataOf`); one loaded at start is mounted eagerly and compared there.
- Push delivery (broker-30): a consumer of `mode: 'push'` starts no consumer of the driver;
  `subscribe` gives it a `BrokerPush` of the base (`_push`) that runs the messages of one
  `deliver` in order through the same `_handle` / `_consume` as a pulled message, with a
  `ConsumeMode` (`isPushed`: the dead letter opens the broker and creates `<topic>.dlq`;
  `isSingleTry`: a failed try with tries left returns `RetryLater` instead of waiting). The
  listener pool keeps each subscription with its broker and mode, so `listeners.deliver` finds it
  by topic and group; `prepare` marks a pushed listener `use(name)` without `inbound` and never
  holds it back. Drivers need no code for it.
- The fields of a config class that say where and as whom a broker connects (servers, URLs,
  regions, credentials, FIFO / sessions / ordering) are `@Sealed()` (`dsr.9.1`): they never change
  while running. Only tuning fields (concurrency, waits, retries, timeouts) and per-call defaults
  stay open. Each driver's `setup.test.ts` lists its sealed fields.
- The correlation id travels in `correlation-id` (`correlation.toEvent` / `fromEvent` of
  `@leyyo/core`), the context fields marked `propagate` in the W3C `baggage` header
  (`propagation`); the broker writes both and sets them again in the listener's context, the
  baggage only when the broker trusts it (`propagation.fromInbound`: the broker's own setting wins; without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by default); `isBaggageTrusted`). Dead letters drop the
  headers the logger masks (`logger.piiKeys()`), so no credential is kept.
- Topics and groups follow `nam.9`: `<domain>.<event-name>`, groups `<service>.<purpose>`, one
  group per instance for a broadcast, and `<topic>.dlq` created and written only by the broker. A
  breaking change of the payload raises `dataVersion` (a header) on the same topic; only one that
  consumers cannot read side by side moves to a topic ending in one version segment, `v2`, `v3`,
  ... (`nam.9.2`, decided 2026-12-16 after the developer culture: a version in the name is
  allowed, not refused). The first version has none, so `v0` and `v1` are never written; such a
  segment, or a version anywhere but at the end, is warned about once, not refused, so the topics
  in use keep working (broker-t113, broker-t472).
- An error is logged once (`log.5.3`): the base logs why `onMessage` rejects (an overrun, a stop
  between tries or during one, a dead letter that could not be published), so a driver logs the redelivery
  without the error; a driver logs only its own failures (an ack, a delete, a completion).
- Hooks (leyyo/common-mono's `docs/hooks.md`): `brokers.hook(...)` adds to `brokerHooks`
  (`src/hooks.ts`, `HookSet<BrokerHook>`, `BrokerHook = SourceHook`). `BrokerBase.connect()` runs
  the driver's protected `open()` and then tells the hooks (`sourceHookTool.opened`); `close()`
  tells them after `disconnect()`. Drivers implement `open()`, never `connect()`.
- Endpoints for a hook attached late (2026-12-23): `src/pool.ts` registers the area's source
  (`messagingHookTool.registerSource(brokerHooks, ...)`), which reads `$leyyo.endpoints()` of the
  attached brokers: the endpoints of the living readers and of the writers `declare` marked in
  the writers cache. A new place that calls `messagingHookTool.declared` must be readable there
  too, with the same input. Drivers need no code for it.
- A broker's own hooks (`.hook(...)` of `BrokerSetup`, the one setup method that may repeat) go
  into a `HookSet` of that setup; it hands the set to the broker with `$leyyo.setHooks(...)` right
  after the factory, so drivers need no code for it, and the base passes it as `own` to
  `sourceHookTool`. The base never checks the area's `isEmpty` itself: the hooks of every data
  source (`sourceHooks` of core) or the broker's own may be there without the area's;
  `sourceHookTool` builds nothing when no hook would take the event. Tests that use `sourceHooks`
  reset it with `sourceHooks.$testReset()`.
- `brokerHookTransport` (`src/hook-transport.ts`) is the broker transport of every Leyyo hook, on
  `leyyo.{channel}` topics. The public `publish`, `subscribe` and `ensureTopics` refuse `leyyo.`
  topics (an exception to `nam.9.1` that only Leyyo uses); the transport goes through
  `$leyyo.publish` / `$leyyo.subscribe`, which take them. `$leyyo.subscribe(options, service?,
instance?)` replaces the service and, for a broadcast, the instance (the pod's `HOSTNAME`) in the
  group. `consume` maps `HookConsumeOptions.mode` of `@leyyo/core` onto it: `shared` is the
  group per service, `broadcast` the base's broadcast group per instance (`isBroadcast`). A
  `request` is answered with a `HookReply` of core, opened with `hookReplyTool.unwrap`; anything
  else fails with `HookReplyInvalidError`. `brokerHookReplier` is the answering side
  (`hookReplyTool.ok` / `fail`).
- `send` of the hook transport reads `$leyyo.isClosed()` (set by `close`, cleared by the next
  open) and `$leyyo.onOpened(listener)` (called after every open, after the `opened` hooks; a
  listener that throws is logged and never fails the open): events before the broker's host took
  it are held (at most 1000) until the next open, events after `close` are dropped at `debug`.
- A handler may stop its own subscription or close its own broker (`[n.7]` of `brokerSuite`): the
  base knows from an `AsyncLocalStorage` which subscription's handler calls, begins that
  consumer's stop without waiting for it (a driver's stop waits for its running handlers) and logs
  a failure of it; until 2026-11-16 the handler waited for itself until `handlerTimeoutMs`. A
  close from a handler also begins the driver's close of the connection without waiting for it
  (RabbitMQ's close waits for its consumers, so for that handler). A call from anywhere else still
  waits. `drain()` of `BrokerMemory` (a test helper) still waits for every
  group.
- A payload check (broker-11, `src/payload-check.ts`): `brokerPayloadChecks` keeps one
  `BrokerPayloadCheck` per broker name, as `brokerEventLedgers` keeps the inboxes. `BrokerHost`
  calls its `prepare` at bootstrap with `producers.events(container)` (never in a task),
  `_brokerPublish` its `outgoing` for every input before anything is sent (not for `leyyo.`
  topics), and `_consume` its `incoming` inside each try (not for a dead letter); a rejection
  there that is not a `ServiceUnavailableError` ends the tries like a `ValidationError`. Drivers
  need no code for it. `@leyyo/broker-schema-registry` is the one implementation: it speaks the
  Confluent Schema Registry REST API through `HttpClient` of `@leyyo/http` (never `fetch`),
  makes its schemas with `SchemaBuilder` of `@leyyo/doc` and validates with `z.fromJSONSchema`
  and `validator` of `@leyyo/rule-zod` (no `ajv`, the leyyo `zod` rule). Its second round
  (design 29): `SchemaInliner` writes every class into the schema where it is used (no class
  name in a registered schema), `outgoing` checks the payload against the event's own schema
  before the id is asked, `incoming` asks the subjects of an id once
  (`GET /schemas/ids/{id}/subjects`), `schemaRegistryMetrics` holds the
  `broker_schema_registry_*` metrics (labels: `connection`, `op`, `cache`, `kind` only), and
  `attach()` registers the health check `broker-schema-registry-<name>`, not critical.
- Binary payloads (design 31): `WireMessage.value` is a text or bytes. A driver that carries bytes
  sets `canCarryBytes`, sends `wireValueTool.write(value)` and gives `wireValueTool.read(body)`; one
  that does not sends `this.textOf(topic, message)`, never a base64 text. `brokerSuite` checks both
  (broker-t572). The formats live in `workspaces/schema-registry`: `PayloadShaper` reads the shape
  of a payload from its inlined JSON Schema, `AvroFormat` and `ProtobufFormat` write its schema and
  its bytes, `PayloadFitter` refuses what an encoder would drop or round, `SchemaFrame` is the
  wire format of a registry (`confluentFrame`, `glueFrame`) and `SchemaRegistryApi` the registry
  itself (`SchemaRegistryClient`, `GlueRegistryClient` under `src/glue/`, the entry `/glue`).
- The Confluent wire format is the Kafka driver's own (`src/schema-id-frame.ts`,
  `shouldFrameSchemaId`): `send` and `PartitionReader` move the id between the `schema-id`
  header and the first five bytes of a JSON value, and leave a binary one as it is; the base
  and the other drivers know nothing of it; the driver names the header itself, since it does
  not depend on `@leyyo/broker-schema-registry` (which depends on the driver only in its tests).
- Every package registers itself with `packageGuard` in `src/leyyo/guard.ts`, the first import of its
  `index.ts`.

## Rules shared by the messaging areas

broker, pubsub, queue and mqtt follow the same rules (decided 2026-11-16, audit wave 4); a change
to one of them is made in all four:

- Grace of a timed-out handler or job: 5 % of its timeout, at least 1 s, when not given
  (`handlerGraceMs`, queue's `jobGraceMs`). 10 % would push the broker's defaults (4 tries of 60 s)
  past Kafka's poll interval of 300 s.
- Time limit of a call (`dsr.10.3`): `callTimeoutMs`, 120000 by default, `0` turns it off, a tuning
  field of every driver's config (`BROKER_{DRIVER}_CALL_TIMEOUT_MS`). The base runs every call of
  a driver within it (`bounded`); past it the call fails with `{Area}TimeoutError` (504), which
  never marks the connection down, and what the call makes later (a consumer) is stopped.
- Fencing (2026-11-16): a driver whose server lends a message or a job for a while (a visibility,
  a lock, an ack deadline, a claim) and that cannot keep it (no extension worked for the lease
  less one interval, or the library says the lease is gone) aborts the `leaseLost` signal of the
  wire message; the base aborts the handler's signal with that reason, stops waiting like at the
  timeout and fails the try back without retrying it here, so it never runs next to the consumer
  that has it now. SQS (broker and queue), NATS `working()`, RabbitMQ (the channel of the
  message closed), BullMQ (`lockRenewalFailed`, or no `locksRenewed` in time) and the pg-boss
  claim do it; GCP, Service Bus and Kafka keep their leases inside the library; pub/sub and MQTT
  lend nothing.
- A close gives the driver's close of the connection `callTimeoutMs` too: past it the close is
  given up with one warning, so a half-open socket never holds the shutdown. A call a driver makes
  on its own, outside the base (a receive, a delete or a visibility change of an SQS loop), gets
  the same limit through its library's abort signal; a library without one is bounded by the base.
- Health check (`inf.8.2`, `inf.3.4`): `ping` asks the server one cheap question (`pingServer`)
  that reads and writes no data; a driver whose library has none only checks the connection, and
  its README says so. The host probes a connection known to be down with
  `isConnected ? ping() : connect()`. Past the ping the check looks at the readers of the pod
  (2026-11-26, broker and queue; 2026-12-16, pubsub and mqtt): a reader that should take messages
  and does not (its loop ended by itself, a resume failed, its subscription was lost and not
  restored) makes the check `DOWN` with the readers in its details, so the service turns
  `DEGRADED`; a paused one is not down. What waits for a reader (the lag) is read only where the
  driver asks it in one cheap call, at the check, and set on a gauge; never a failure of the
  check. pubsub and mqtt check their readers without a lag: they have no backlog to read.
- Pause and resume of readers: a reader is registered before it starts, so a pause or a close
  that comes while it starts reaches it; a resume that fails is logged, the reader stays paused
  and is tried again in the background with the waits of `retryDelayOf` until it runs, a pause
  holds it, it stops or the broker closes (2026-11-18, the same in queue, mqtt and pub/sub), and
  the other readers still resume.
- A running handler on a stop, a close and a pause (2026-11-24): a stop of a reader (its
  `stop()`) or a close of the connection aborts the signal of every running handler of it with the
  area's 503 error, so a shutdown is as short as the handlers allow; the handler that asked for it
  (it stops its own reader or closes its own connection) keeps its signal and ends by itself. What
  follows is the area's own:
  - queue: `QueueWorkerStoppedError`; the stop waits for each handler at most `jobGraceMs`. One
    that ended by then answers as it ended; one still running fails its try, which is tried again
    while tries are left. A pause aborts nothing.
  - broker: `BrokerUnavailableError` (`op: 'stop'`), also on a pause, which stops the consumer. The
    try is not tried again in the process and never goes to the dead letters: it fails back to the
    driver and comes again. The stop waits for a handler that ignores its signal up to its timeout.
    The messages not begun are given back at once: the rest of a batch (SQS, Service Bus), a
    message waiting for a slot (NATS `nak`), the messages queued behind the one in hand (Pub/Sub
    `nack`).
  - pubsub: `PubsubUnavailableError` (`op: 'stop'`), for the running handler and those of the
    messages held. A failure then is counted `dropped`, not logged as failed; the message is gone
    (at most once). The stop waits at most `stopTimeoutMs`. A pause aborts nothing.
  - mqtt: `MqttUnavailableError` (`op: 'stop'`), for the running handler and those of the messages
    held. A failure then is counted `dropped`, not logged as failed. After a stop the message is
    acknowledged; after a close it is not, so the server sends it again to the next session. A
    handler that ignores its signal is waited for up to its time limit. A pause aborts nothing.
- Errors of the library: Unavailable (503, marks the connection down), Quota (429), Timeout (504),
  a refused message (413 and the like), and `{Area}AuthenticationError` (500, refused credentials
  or grants, never marks the connection down), per driver in `errorClassOf`.
- Per-topic caches and backlogs are bounded (`prd.6.1`): `maxTopics` (1000) here; an evicted
  client is closed.
- Isolated workers (common-1463, decided 2026-11-28): inside an isolated worker of `@leyyo/core`
  (`isolated.isWorker`) the producers open no connection of their own. broker `publish`, queue
  `add` / `addFlow`, pubsub `publish` and mqtt `publish` (and the `@Publish`, `@Enqueue`, `@Emit`,
  `@PublishTopic` methods) go to the main thread through `isolated.relay` of `@leyyo/core`
  (`src/relay.ts`: `leyyo.{area}.publish`, queue `leyyo.queue.add`) with the call's context; the
  main thread publishes on its connection of the same name and answers the result or the error,
  revived by FQN. JSON data crosses as the JSON that would be sent. The host registers the main
  thread's side at bootstrap and removes it at shutdown; in a worker the host does nothing (no
  connection, no listener, worker, subscriber or embedded broker). The cost is measured by
  `workspaces/base/bench/relay.bench.ts` of each area (`npm run bench`, tst.3; Apple M3 Max, Node.js 26.12.1, 2026-12-16; the
  worker's start taken off): a relayed call takes about 27 to 43 µs awaited one by one and about
  22 to 30 µs when many go at once, against about 1.3 to 3.6 µs on the main thread; each base
  README gives its area's numbers.
- A bench that needs a package above the base lives in that package's own `bench/` folder
  (`workspaces/schema-registry/bench/outgoing.bench.ts`: the checks of a published payload with
  a registry attached); `npm run bench` at the root runs every `*.bench.ts`.
- A publish input built by a `@Publish` method is recorded in `checkedInputs`
  (`workspaces/base/src/checked-inputs.ts`, never exported from the package) and frozen; the
  broker reads the record to fill `BrokerCheckedPayload.checkedType`. It holds only while the
  method's check, `publish` and `_wire` stay in one synchronous turn: an `await` put between
  them would let the caller change the data after the check (design 30, broker-t565).
- Connection scope (sql-22, 2026-11-28): `connectionScope` of the options (`{Area}ConnectionScope`,
  `process` or `request`), given in code only; `connectionScopes` of the driver says which it runs,
  and the base refuses another at attach (options in code) or at the config read
  (`leyyo.{area}.unsupported-scope`). Every driver runs `process` only. With `request` the base
  refuses `eager` (the option, the driver's key or `BROKER_EAGER`; `leyyo.broker.eager-request`)
  and, at start, a reader that pulls from the connection (`leyyo.broker.request-inbound`), as a
  reader lives past any request; a direct pulling call (`subscribe` in pull mode) throws the same
  error. Under `request` the driver's default eagerness is ignored: the connection never opens at
  start. A driver built on another area's connection compares
  `connectionScope: 'process'` as no value in `shareOf`, so naming the default on one side still
  shares.
- Readers of an optional connection that was down (common-1590, 2026-12-02): the listeners,
  workers and subscribers that wait for it are mounted by the restore of the connection
  (`ConnectionSpec.restore` of `@leyyo/core`), which the core runs each time the connection is back
  and again with backoff while it fails, whatever the error; `mountWaiting` keeps a reader that
  fails and throws the first error, drops one only on a developer error, and the health check is
  `DOWN` (`waiting`, `connection: 'restoring'`) until all are mounted. The host's probe only asks
  the server (`connections.probe`).
- Waits between tries come from `@leyyo/util-retry` (`retryTool.delayOf`, `retryTool.wait`), never
  a local copy (`prd.5.4`); reconnects spread their waits by ±20 %.

## Tests

- Vitest; tests live in each package's `test/` folder as `*.test.ts`, named by their id
  (`[broker-t12] ...`, numbers from `commands/next-id.cjs` of leyyo/common-mono).
- `describe`/`test` are imported from `vitest` (never `it`); assertions use `node:assert`
  (`import { strict as assert } from 'node:assert'`), and `testMatch` of `@leyyo/core/testing`
  where it has no form (`same`, `like`, `error`, `anyOf`, `text`, `someOf`). Never Vitest's
  `expect`; ESLint asks for `test` and for an assertion in every test.
- Every driver runs the shared suite of `@leyyo/broker-testing` (`brokerSuite`) against a real
  server when its own key is set (`dsr.7.1`); it uses topics and groups of its own and deletes
  them, and is skipped otherwise. The memory broker (`BrokerMemory`) runs it always.
- Every event ledger (`BrokerEventLedger`, the inbox) runs `ledgerSuite` of
  `@leyyo/broker-testing`: the memory and cache ledgers in `workspaces/base/test/ledger-suite.test.ts`,
  the records ledger (`@leyyo/broker-records`) on the memory record store always and on
  PostgreSQL and MySQL when `SQL_POSTGRES_HOST` / `SQL_MYSQL_HOST` are set (`ly-postgres`,
  `ly-mysql`).
- `npm run test:dist` runs the tests on the built packages (after `npm run build`);
  `LEYYO_TEST_MODE` is `dist` then, `source` otherwise (`vitest.shared.ts`). What a package exports
  is imported by its name, never from `../src/...`; a test reaches an internal through the public
  API where it can (a memory ledger through `brokerEventLedgers.attachMemory`, the records ledger
  through `BrokerInboxRecords`: `recordsLedgerOf` of `workspaces/records/test/records-ledger.ts`).
  A test that needs an internal module itself (the cache ledger's factory, `PartitionReader` and
  `schemaIdFrame` of `@leyyo/broker-kafka`) is a test of the sources only: it is skipped under
  `dist` (`test.skipIf(IS_DIST)` / `describe.skipIf(IS_DIST)`) and loads the module with
  `await import(...)` in a `beforeAll` or in the test, never with a static import, which would
  register the package's classes a second time beside the built copy (`FQN "…" is already used`)
  (2026-12-23).
- A suite gated on a real server says what it runs against, first in its `describe`:
  `vitestKit.useRealRun({ package, target, kind })` of `@leyyo/test/vitest`. A full run with the
  server keys set and `LEYYO_REAL_RUNS=1` (`LEYYO_REAL_RUNS=1 npm test`) records it in
  `docs/real-runs.json`; never with a filter (`-t`, one file), which would be recorded as the run
  of the package.
- The contract of every data source area (pool, setup, host, attach guard, optional connections,
  closed and dropped connections, health checks, hooks, metrics) runs from `dataSourceContractSuite` of `@leyyo/test/vitest` in
  `workspaces/base/test/contract.test.ts`, through the memory broker; the guard tests of every
  package are `guardSuite(...)`. Config sources, thrown errors, waits and the keys of a server
  suite come from `testTool` of `@leyyo/core/testing`. The local containers are the `ly-*` ones of
  leyyo/docker-compose (`test-containers/README.md`, with their Env blocks), started with
  `docker compose -f ~/projects/leyyo/docker-compose/test-containers/compose.yaml --profile <name> up -d`.
  | Variable                          | Local container                                                 |
  | --------------------------------- | --------------------------------------------------------------- |
  | `BROKER_KAFKA_BROKERS`            | `ly-kafka-test` (`localhost:39095`)                             |
  | `BROKER_KAFKA_BROKERS` (Redpanda) | `ly-redpanda` (`localhost:49092`)                               |
  | `BROKER_RABBITMQ_URL`             | `ly-rabbitmq` (`127.0.0.1:35672`)                               |
  | `BROKER_RABBITMQ_MANAGEMENT_URL`  | `ly-rabbitmq` (`http://127.0.0.1:45672`); tests only, `t245`    |
  | `BROKER_NATS_SERVERS`             | `ly-nats` (`127.0.0.1:44222`)                                   |
  | `BROKER_AWS_ENDPOINT`             | `ly-localstack` (`127.0.0.1:34566`), with `BROKER_AWS_REGION`   |
  | `BROKER_GCP_EMULATOR_HOST`        | `ly-pubsub-emulator` (`127.0.0.1:38085`)                        |
  | `BROKER_AZURE_CONNECTION_STRING`  | none; `BROKER_AZURE_ADMIN_CONNECTION_STRING` for the emulator   |
  | `BROKER_SCHEMA_REGISTRY_URL`      | `ly-schema-registry` (`http://127.0.0.1:38089/apis/ccompat/v7`) |

## Notes from the todo (2026-11-09)

- More drivers: every driver of `workspaces.md` is done (Kafka, RabbitMQ, NATS JetStream, AWS,
  GCP, Azure); a new one comes when a use needs it. leyyo/pubsub-mono handed the clouds over on
  2026-11-07.
- Left out (2026-11-07): ActiveMQ (JMS-era, no use yet), Pulsar (heavy to run, no use yet), Redis
  Streams (Redis is a cache without a disk, `cas.1.3`). Job queues live in leyyo/queue-mono, MQTT
  in leyyo/mqtt-mono.

## Before committing

`npm run check` must pass. Packages version on their own: every commit raises the version of each package it changes and leaves the others as they are. Stage the files (`git add`), then `leyyo commit "<message>"` raises the build number of the changed packages when needed (`leyyo bump minor -w <workspace>` and the like for a bigger step). The pre-commit hook (`leyyo guard`) refuses a commit that leaves a changed package at its version in `HEAD` or moves the version of a package that did not change.

The local Kafka is shared with other projects: tests create only topics and groups of their own
run, and delete them at the end.
