# Design

Message brokers of the Leyyo platform: Kafka, RabbitMQ, NATS JetStream and the brokers of the
clouds (SNS + SQS, Pub/Sub, Service Bus), in the same shape as the other leyyo data-source repos
(`dsr`): a named connection set up with `.configure(...)`, opened at bootstrap when a listener
needs it (or it is eager), else on its first use, closed by the lifecycle, in a pool and in DI,
with a health check, metrics and mapped errors. The READMEs keep the reference of each package;
this file gathers the reasons.

## 1. Goals

- One API over every broker: code written against `brokers.get(...)` does not change when the
  driver does; moving a service from RabbitMQ to Kafka changes one setup line, not every handler.
- The same retries, dead letters and replay on every broker, also where the broker or its usual
  client has none (Kafka has no dead letter topic).
- Every received message runs in a context of its own (correlation id, data version, the
  `messaging` fields of `@leyyo/core`), through the handler pipeline of `@leyyo/core`.
- A broker is a messaging system that keeps messages and acknowledges them. Signals that may be
  lost go through leyyo/pubsub-mono, jobs taken by one worker through leyyo/queue-mono, MQTT through
  leyyo/mqtt-mono.

## 2. Packages

| Folder                       | Package                         | Class                  | Library                                                |
| ---------------------------- | ------------------------------- | ---------------------- | ------------------------------------------------------ |
| `workspaces/base`            | `@leyyo/broker`                 | `BrokerBase`           | none                                                   |
| `workspaces/records`         | `@leyyo/broker-records`         | `BrokerInboxRecords`   | `@leyyo/record` (a peer)                               |
| `workspaces/schema-registry` | `@leyyo/broker-schema-registry` | `BrokerSchemaRegistry` | `@leyyo/http`, `@leyyo/doc`, `@leyyo/rule-zod` (peers) |
| `workspaces/kafka`           | `@leyyo/broker-kafka`           | `BrokerKafka`          | `@confluentinc/kafka-javascript` (KafkaJS API)         |
| `workspaces/rabbitmq`        | `@leyyo/broker-rabbitmq`        | `BrokerRabbitmq`       | `rabbitmq-client`                                      |
| `workspaces/nats`            | `@leyyo/broker-nats`            | `BrokerNats`           | `@nats-io/transport-node`, `@nats-io/jetstream`        |
| `workspaces/aws`             | `@leyyo/broker-aws`             | `BrokerAws`            | `@aws-sdk/client-sns`, `@aws-sdk/client-sqs`           |
| `workspaces/gcp`             | `@leyyo/broker-gcp`             | `BrokerGcp`            | `@google-cloud/pubsub`                                 |
| `workspaces/azure`           | `@leyyo/broker-azure`           | `BrokerAzure`          | `@azure/service-bus`                                   |

- `@leyyo/core` is a peer dependency of every package; `@leyyo/broker` is a peer dependency of
  every driver. The library of a driver is installed by that driver only.
- A driver loads its library with `await import(...)` in `open()` (types with `import type`), so
  importing the driver loads none. A cloud driver re-exports its SDK from its `/sdk` entry
  (`@leyyo/broker-aws/sdk`), never from its main entry; importing `/sdk` loads it.
- There is no `broker-contracts` and no `broker-types`.
- `@leyyo/broker/testing` holds `BrokerMemory`, `@leyyo/broker-testing` the shared
  `brokerSuite` and `ledgerSuite`, so `/testing` loads without Vitest.

## 3. Lifecycle

- `.attach()` adds the broker to the pool (`brokers.get(name)`, `main` by default); `BrokerHost`
  opens and closes the brokers with the lifecycle through `connections` of `@leyyo/core`
  (`register`, `start`, `ensureOpen`).
- The config of every broker is read and checked at bootstrap, together with every other section
  of the application, also for a broker that opens later: one `ConfigLoadError` names every missing
  or wrong key.
- **Lazy open.** A broker with a listener on it (`@Listener` or `listeners.lazy`) opens at
  bootstrap, before its listeners subscribe, unless its listeners are pushed (`mode: 'push'`),
  which open nothing. Any other opens on its first publish (or `subscribe`,
  `ensureTopics`, a replay); `_run` of `BrokerBase` opens it, and concurrent first calls share one
  open. That first call pays
  the connect and the load of the library, and a wrong secret or an unreachable server shows there.
- **Eager.** `.configure({ eager: true })`, `BROKER_{DRIVER}_EAGER` or `BROKER_EAGER` opens a
  broker at bootstrap without listeners. `BROKER_EAGER` (`BrokerConfig`) wins over the driver's
  key and over `eager` of every broker.
- **The memory default.** A driver says whether its brokers open at bootstrap when nothing else
  decides in `static defaultEager`: `false` on `BrokerBase`, `true` on `BrokerMemory`, which loads
  no library and opens nothing real, so a test finds it open right after the start with its
  `native` at hand. `eager: false` or `BROKER_EAGER=false` leaves it for its first use.
- `.native` of a broker that is not open throws `leyyo.broker.not-open`, `BrokerMemory` included:
  before its first open and again after `close()`.
- **Listeners held.** `listeners: false` (`BROKER_{DRIVER}_LISTENERS=off`, or `BROKER_LISTENERS=off`,
  which wins) compiles and checks the listeners at bootstrap but does not subscribe them; they are
  logged once at `info` and listed as `held` in the health check. `listeners.start(broker?)`
  subscribes them later and opens the broker when it is not open; `listeners.held(broker?)` names
  them.
- **Lazy listeners.** `listeners.lazy(entry, { topics, ...options })` declares a listener by the
  FQN of its class, an entry of a unit; the declaration is the only source of its options (the
  class has `@Listener()` without options, `leyyo.broker.lazy-declared-twice` otherwise). At
  bootstrap the FQN is checked against the units (`leyyo.broker.lazy-without-unit`) and the
  consumer subscribes with the declared topics; the class is loaded through `lazyHost` of
  `@leyyo/core` on the first message, once, and compiled against those topics
  (`leyyo.broker.lazy-topics-mismatch`). A failed load is a failed try of that message (retries,
  then `<topic>.dlq`) and is forgotten, so the next try loads again; the consumer keeps running.
- **Attached late.** A broker attached after the host's bootstrap hook (in a later bootstrap
  hook, a ready hook, or while the application runs) joins as it is attached: `connections`, its
  health check, its config, its listeners and producers, its payload check, the open of an eager
  one; `connectLate` (at `ready` and `verify`) fails the start on a failure of it (decision 28).
- In a task of `leyyo run` no listener is mounted, so every broker that is not eager opens on the
  task's first publish.
- `static direction` is `mixed` for a broker; a listener on a driver that only publishes
  (`outbound`) stops the start with `leyyo.core.connections.inbound-on-outbound`, held back or not.
- A required broker whose first open fails fails that call with `BrokerUnavailableError` and is not
  marked down, so its next use tries again. An optional one (`.optional()`) is marked down, fails
  its calls at once and is opened again in the background; its listeners subscribe once it is back.
  The listeners come back through `ConnectionSpec.restore` of `@leyyo/core` (common-1590, 2026-12-02): the
  core runs the host's restore each time the connection is back, by a background try or by an
  operation's success, and runs it again with backoff while it fails, whatever the error; before,
  the probe mounted them and one error other than a 503 dropped them for good while the health
  check said `UP` (review 2: 10a-01, 10b-02, 10c-01, 10d-03). The check is `DOWN` while one waits
  (`waiting`, `connection: 'restoring'`); a developer error is dropped and logged.
- `BrokerBase.connect()` runs the driver's `open()`; drivers implement `open()` and `disconnect()`,
  never `connect()`. The close of the driver is bounded by `callTimeoutMs` (`0`: no limit), so a
  half-open socket never holds the shutdown until SIGKILL. A plain `close()` waits for the
  consumers to stop, each handler up to its own time limit; under the lifecycle's shutdown the
  readers, the consumers and the driver's close each get a third of the budget (and the driver's
  close never more than `callTimeoutMs`). A driver still owns the cleanup of any transport that
  remains open after the caller stops waiting.
- The fields of a config that say where and as whom a broker connects (servers, URLs, regions,
  credentials, FIFO, sessions, ordering) are `@Sealed()` (`dsr.9.1`); the tuning fields (retries,
  waits, timeouts, concurrency) stay open and apply to the next call.

## 4. Topics and groups

- A topic is `<domain>.<event-name>` in kebab-case (`nam.9.1`); the version of the payload
  travels in the `data-version` header (`nam.9.2`). A breaking change that consumers cannot read
  side by side on the old topic may move to a topic ending in one version segment, `v2`, `v3`,
  ...; the first version has none. A `v0` or `v1`, or a version anywhere but at the end, is warned
  about once, not refused.
- A consumer group is `<service>.<purpose>` (`nam.9.6`): the developer gives only the purpose
  (`purpose`, `@Listener({ purpose })`), the service is the service's own name. Every group gets
  every message; the instances of a group share them. So two purposes of one service (an invoice
  generator, a mailer) each get every message, and the pods of one purpose take each message once.
- A broadcast consumer (`isBroadcast: true`), where every instance must receive every message (e.g.
  clearing a local cache), has one group per instance, `<service>.<purpose>.<instance>`
  (`nam.9.7`). The library builds the instance from the pod's `HOSTNAME` (lower case, every other
  character as `-`); the developer never writes it. Shared and broadcast consumers are one flag
  apart, with group names that follow one rule.
- The `group` label of the lag metric is `<service>.<purpose>`, without the instance of a
  broadcast, so the label stays bounded.
- A service, a purpose and an instance are kebab-case (`leyyo.broker.invalid-group`,
  `invalid-purpose`, `invalid-instance`).
- `<topic>.dlq` is created and written only by the broker (`nam.9.4`); `publish` refuses it.
- `leyyo.` topics are Leyyo's own (the hook transport, the commands of its packages); `publish`, `subscribe` and `ensureTopics`
  refuse them, and only `$leyyo.publish` / `$leyyo.subscribe` take them.
- The broker writes `correlation-id`, `data-version`, `content-type` and the W3C `baggage` header.
  A listener takes the baggage fields only when the broker trusts it (`isBaggageTrusted`, else
  `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core`, none by default), since whoever can publish to a
  topic could set them otherwise.
- A publish with a `deadline` writes the `Deadline` header (ISO 8601, UTC) through
  `callDeadline.toMessage` of `@leyyo/core`; `Request-Timeout` is never written to a message.
- A driver whose broker has no message key writes the key into `message-key`
  (`BROKER_KEY_HEADER`).

## 5. Delivery

- A failed message is tried again in the process (`retries`, 3 by default) with a doubling wait
  (`retryDelayMs` 1000 up to `retryMaxDelayMs` 30000), then moved to `<topic>.dlq` with
  `dlq-error` (the FQN of the error class, so `findByFqn` of `@leyyo/core` revives it; never the
  message), `dlq-attempts`, `dlq-topic`, `dlq-group` and `dlq-id`. Data that does not pass `@Input` is not tried again.
  `retries` is at most 100 and the waits at most 300000 ms, so a message never waits for hours
  between its tries or is tried without end.
- A dead letter drops the headers the logger masks (`logger.piiKeys()`), since dead letters are
  kept for days (forever on some brokers) and go back to the topic on a replay.
- A replay drops a dead letter past its deadline (acknowledged, warned about, counted as
  `expired`), since the topic's consumers would not run it.
- One dead letter is replayed or discarded by its id (broker-642, broker-643, 2026-12-28) only where
  the broker shows a message without taking it: `WireDeadLetters` of the driver (NATS, memory). A
  queue that hides what it shows would delay letters by a list, and one that counts deliveries
  would drop them, so those drivers refuse instead of trying. Kafka only lists (broker-655): a
  consumer in a group of its own, placed at the committed offsets of the replay's group, reads up
  to the ends taken before and commits nothing. The replayed letter carries
  `replay-only`, which every group but its own skips; the ledger alone would not do, since it may
  be off. On NATS the list starts at the acknowledged floor of `<service>.dlq-replay`, as a stream
  keeps what a replay moved; with a `concurrency` above 1 a letter moved out of order just above
  that floor may be listed once more, and the ledger drops its copy.
- `broker.replay(topic)` sends each dead letter to the topic before it leaves `<topic>.dlq`, so a
  stop between the two sends it twice and never loses it. It reads what the driver keeps for the
  `.dlq` topic, or the log with the group `<service>.dlq-replay` (Kafka, NATS), so a second replay
  moves only what came since. The group a letter failed in (`dlq-group`) settled its event, so the
  replay sends the group and the letter's own id (`dlq-id`) along as `replay-group` and
  `replay-id`: that group claims the id instead of the event and runs the letter once more, while
  the groups that handled the event drop it as a copy (broker-t592). A letter without the two (a
  broker's own dead letter) keeps its event. A replay ends at the first letter that failed again
  meanwhile, so an unfixed cause never sends the same letters round. It runs as a task once the cause is fixed, never by a service while
  it serves.
- One try takes at most `handlerTimeoutMs` (60000). Past it the try's signal is aborted with
  `HandlerTimeoutError` and the base waits `handlerGraceMs` (5 % of the timeout, at least 1 s). A
  handler that does not end then fails back to the driver, not to the dead letters, so two tries of
  one message never run side by side in a process. A promise cannot be cancelled, so a handler must
  honour its signal and stay idempotent.
- The calls a handler makes follow a second signal of the try (`callSignal`, 2026-12-25, the owner's
  decision): the time limit and a lost lease cut them, a stop never does, so a deploy does not cut a
  payment in flight. `message.signal` aborts at a stop too, so it could not be the one. A lease that
  goes because the broker closed its own connection after the drain counts as the stop (broker-t628).
- Redeliveries of the broker count as tries (2026-11-26): a message the broker gives back again and
  again (a handler past its grace, a pod that dies on it) reaches `<topic>.dlq` untried as
  `BrokerDeliveryLimitError` once its deliveries used up `retries + 1`. The count is the server's,
  or on Kafka the driver's own per partition, since Kafka counts no deliveries.
- A dead letter whose handler fails is given back to the driver, never acknowledged (2026-11-26):
  there is no `.dlq.dlq` to move it to, and dropping it would lose it.
- A stop (of a subscription, a pause, a close) aborts the signal of the running tries with
  `BrokerUnavailableError` (`op: 'stop'`), so a drain is as short as the handlers allow. Such a try
  is not tried again here and never goes to the dead letters: the message comes again. A handler
  that stops its own subscription or closes its own broker keeps its signal; the base knows it from
  an `AsyncLocalStorage`, since waiting for that consumer would wait for the handler itself.
- Fencing: a driver whose server lends a message for a while and cannot keep the lease aborts the
  handler's signal and fails the try back without retrying it, so it never runs next to the
  consumer that has it now (SQS, NATS `working()`, RabbitMQ when the channel of the message
  closed). GCP, Service Bus and Kafka keep their leases inside the library.
- A message without `data-version` is version 1; one whose `data-version` is not a positive integer
  goes to the dead letters untried (`BrokerDataVersionInvalidError`, 422).
- A message past its deadline (`Deadline`, read with `callDeadline.fromMessage` before every try)
  is not run, not tried again and not dead-lettered: it is acknowledged, logged once (a warning
  with the tries it had) and counted as `expired`; a try within it runs with the deadline in its
  context. Dead letters (`.dlq`) are read whatever their deadline.
- The inbox of a consumer (the event ledger, outbox-65, broker-433): a message with an `event-id`
  header is claimed for its topic and group before its first try (one atomic write, for every try
  and wait of the delivery), marked finished for `eventWindowMs` (24 h, `0` off) once it is
  settled (`ok`, `dead-letter`, `expired`), and released when it comes again (a failed try given
  back, a stop, a lost lease, an overrun), so a failed handler never leaves its event taken. A
  copy that finds the event finished is acknowledged without a run and counted in
  `broker_messages_duplicate_total`; one that finds it held is never acknowledged: a pulled copy
  waits in its delivery until the event is finished (dropped) or free (run), a pushed one is
  given back with a delay (`BrokerEventHeldError`, decision 32). A message without the header is never dropped. The ledger of
  a broker is the one attached to its name (`brokerEventLedgers`), else a cache connection
  (`eventLedger`, shared by the pods), else the memory of the process (one pod, 100000 events).
- `waitsForAssignment: true` makes `subscribe` answer once the driver assigned the consumer its
  share (at most 30 s), so a test or a startup step does not miss the first messages.

## 6. Errors

- One class per kind: `BrokerUnavailableError` (503, the only one that marks the broker down),
  `BrokerQuotaError` (429), `BrokerTimeoutError` (504), `BrokerMessageTooLargeError` (413),
  `BrokerAuthenticationError` (500, refused credentials or a grant: a problem of the setup),
  `BrokerDeliveryLimitError`, `BrokerDataVersionInvalidError`,
  `BrokerReplayEndedError`, and the
  hook transport's `HookReplyInvalidError` and `HookRequestTimeoutError`. Each driver maps its
  library's errors in `errorClassOf`. A failed open is mapped the same way (broker-t645).
- `callTimeoutMs` (120000, `0` off) bounds every call of the broker (`dsr.10.3`): a ceiling that
  only ends a call that would wait forever. A call past it fails with `BrokerTimeoutError` and
  leaves the connection up; a consumer that starts after its call timed out is stopped.
- An error is logged once (`log.5.3`): the base logs why `onMessage` rejects, so a driver logs the
  redelivery without the error and only its own failures.
- Per-topic caches are bounded (`maxTopics`, 1000, `prd.6.1`); past it the least recently used is
  dropped (its client closed) and made again on its next use.

## 7. Health and metrics

- `BrokerHost` gives every broker a non-critical check, `broker-<name>`, through `healthChecks` of
  `@leyyo/core`; `brokerMetrics` measures through `metricFactory`. `@leyyo/app-infra` plugs into
  these contracts; the package never imports it.
- A broker not opened yet is `UP` with `connection: 'idle'`, without asking the server, so a broker
  nobody used yet never takes a pod out of traffic.
- Once open, `ping` asks the server one cheap question that reads and writes no data
  (`pingServer`); a host probes a broker known to be down with `isConnected ? ping() : connect()`.
- Past the ping the check lists the consumers of the pod (2026-11-26). A `down` consumer makes the
  check `DOWN`, so the service turns `DEGRADED`; a paused or held one is not down. The lag is read
  only where the driver reads it in one cheap call (Kafka: the admin client, 2 calls), and is never
  a failure of the check.
- Metrics: `broker_messages_published_total`, `broker_messages_consumed_total{result}`,
  `broker_message_duration_seconds`, `broker_consumer_lag_messages{group}`.
- Tracing (2026-11-27, broker-329): with a tracer plugged into the core (`@leyyo/app-otel`), each
  try of a message runs in a span `process <topic>` and the dead-letter step in `settle <topic>`,
  children of the message's `traceparent`. The span sits in the base, around the handler, so the
  handler's span is its child and the lines written after the handler (its failure, the dead
  letter) carry the trace; every driver gets it without code of its own.

## 8. Hooks

- `brokers.hook(...)` adds to `brokerHooks` (`BrokerHook = SourceHook`); `connect()` tells them
  after `open()`, `close()` after `disconnect()`. A hook never delays or fails the broker, and
  nothing is built while none is attached. A `@Secret()` field goes out as an HMAC-SHA256 digest
  with `digestKey`, or is left out.
- A broker's own hooks (`.hook(...)` of `BrokerSetup`, the one setup method that may repeat) go
  into a `HookSet` handed to the broker after the factory, so drivers need no code for it.
- `brokerHookTransport` is the broker transport of every Leyyo hook, on `leyyo.{channel}` topics.
  `shared` reads in `<service>.hook-<channel>` (one instance takes each message), `broadcast` in
  `<service>.hook-<channel>.<instance>` (every instance). A request waits for its reply
  subscription's assignment and sends probes to the reply topic until one comes back, since a new
  Kafka group fixes its offset only some time after it joined; it reads only answers that come
  after it started, so a new pod never reads the answers of the past.
- `brokerHookTransport.send` holds the events sent before the broker's host took the broker (at
  most 1000, the oldest dropped with one warning) and publishes them in order on the broker's next
  open (`$leyyo.onOpened`); an event after `close` (`$leyyo.isClosed()`) is dropped at `debug`.
  At start the data sources open in any order, and the hook transport's broker is often not the
  first, so its `opened` events had nowhere to go; at shutdown it may close before the others.
  Publishing anyway failed with `leyyo.broker.not-open` (a warned failed hook) or reopened a
  closed broker and logged `connection down`. Holding is bounded so a broker that never opens
  costs a fixed amount of memory.
- `brokerHookReplier` never retries a reply that cannot be published: a retry would run the
  handler again, and the requester times out anyway. A reply never goes to the request's
  `reply-to`, so a request cannot redirect it.
- The endpoints (`broker.endpoint-declared`, `-observed`, `-assigned`), the pauses of the hub and
  `brokerHubTopics` follow `docs/hooks.md` of leyyo/common-mono; Leyyo's own `leyyo.*` consumers
  are never reported or paused.
- Endpoints for a late hook (2026-12-23, `@leyyo/core` 2.0.271; the agent's own decisions): the
  core keeps no endpoint while no hook takes it, so the pool gives it a source
  (`messagingHookTool.registerSource(brokerHooks, ...)` in `src/pool.ts`), read once when a hook
  of the area comes. It reads what the brokers keep anyway, with the inputs `declared` got:
  `$leyyo.endpoints()` of every attached broker (`brokers.$leyyo.attached()`, which attaches no
  leftover setup) gives the endpoints of its living readers (`BrokerReader.endpoints`) and its
  declared writers; a closed broker gives none, and one opened again gives its declared
  writers again (`_brokerIsClosed`; the same flag in queue, pubsub and mqtt, broker-t562).
  - The base kept no declared writer before: `declare` only told the hooks. `declare` keeps its topics in a map of its own, apart from the bounded cache of writer
    markers, so writing to more than `maxTopics` other topics never drops a declared one (until
    2026-12-24 it was marked in that cache and lost with it). The map keeps at most 10,000, as
    the endpoint memory of core. (broker-t570)
  - Tested on the real servers too (2026-12-24, common-2069): the case is part of `brokerSuite`
    (broker-t569), so every driver runs it where its server suite runs.
  - A broker never attached to the pool is not read (every setup is attached by a read of the
    pool at the latest), nor a relayed broker of an isolated worker, which has no reader.

## 9. Testing

- Every driver runs `brokerSuite` against a real server when its own key is set (`dsr.7.1`), with
  topics and groups of its own that it deletes, since the local Kafka is shared with other
  projects; it is skipped otherwise. `BrokerMemory` runs it always.
- The contract of every data-source area runs from `dataSourceContractSuite` of `@leyyo/test/vitest`
  through the memory broker.
- Every event ledger (the inbox) runs `ledgerSuite` of `@leyyo/broker-testing` (broker-503): the
  memory and cache ledgers of the base always, the records ledger on the memory record store
  always and on PostgreSQL and MySQL when their keys are set.
- The schema registry runs on a fake of the Confluent REST API always and on a real registry
  when `BROKER_SCHEMA_REGISTRY_URL` is set (`ly-schema-registry`, Apicurio Registry through its
  `ccompat` API, or `ly-confluent-registry`, Confluent's own), with subjects of its own run that it deletes. Its wire format test
  (broker-t556) also needs `BROKER_KAFKA_BROKERS` and runs the Kafka driver against `ly-kafka`.
- `BrokerMemory` is for tests, and for an application of one process that may lose its messages:
  outside `development` and `test` it opens only with a stated reason (`BROKER_MEMORY_REASON`, the
  option `memory.reason`), as the memory stores of the locks and the scheduler (broker-637). While
  developing, the application runs on a driver against a local server, as it will in production.

## 10. Drivers

Each driver's README has its options, its mapping and its errors. The choices:

- **Kafka**: the official Confluent client in its KafkaJS-compatible form, a native module over
  librdkafka. Missing topics are created with `partitions` (3), so the cluster's automatic topic
  creation can stay off. The producer is idempotent (`acks` -1, at most 5 in flight), set by the
  driver so `.native(...)` cannot loosen it: the order of a partition survives the library's
  retries. A consumer reads through a partition reader of the driver (2026-11-27, broker-326):
  the library fetches only while no message is in hand, so handling a message inside its
  `eachMessage` stalled every partition behind one slow message. Its `eachMessage` only queues the
  message; the reader handles up to `concurrency` partitions at once, each in its order, pauses a
  partition at 100 waiting messages and resumes it at 50, and commits the next offset of a message
  only once it is handled (`autoCommit` off, since the library would commit it once queued). A
  revoke and a stop wait for the messages in hand and commit them. Partitions already lost
  (`assignmentLost()` of the rebalance) abort `leaseLost` of the message in hand instead, since
  another consumer may have it (2026-12-25, broker-t631). The retries hold the
  partition, so the driver raises the poll interval when the tries of a message may outlast it, up
  to the 12 h librdkafka allows. Redpanda needs no package of
  its own: it speaks the Kafka protocol.
- **RabbitMQ**: `rabbitmq-client`, which reconnects and declares its queues again on its own. A
  topic is a durable fanout exchange, a group a quorum queue. The queues have no dead-letter
  exchange (a group reads several topics, and a new queue argument would fail every queue declared
  before it with `PRECONDITION_FAILED`), so the driver counts `x-delivery-count` itself and moves a
  message to `<topic>.dlq` on its `deliveryLimit`-th delivery, before the quorum queue drops it. A
  broadcast group gets an exclusive queue that goes with its connection. Publishing has a connection
  of its own (2026-12-24): a memory or disk alarm blocks the connections that publish, and with one
  for both the consumers stood still too, so the queues never emptied and the alarm never ended.
  Publishes fail at once while it lasts; dead letters wait.
- **NATS JetStream**: a topic is the subject of a stream of its own, a group a durable pull
  consumer. A message is pulled only when the consumer takes it, so none waits unseen in the
  client's buffer. Streams are bounded (7 days, dead letters 14, Leyyo's own a day, replies an
  hour), and a stream made with other limits gets these on its next use, so an upgrade bounds the
  streams of a running system. Plain NATS, without JetStream, is pub/sub (leyyo/pubsub-mono).
- **AWS**: SNS topics and SQS queues, FIFO by default so messages of one key keep their order as
  with Kafka. Names use `_` for dots (SNS names cannot have them). A broadcast queue is tagged and
  renewed by a heartbeat, and a reaper removes those of gone pods: SQS has no idle deletion and
  every pod has a new `HOSTNAME`, so the queue of a killed pod would get every broadcast message for
  ever. The queues have no `RedrivePolicy`: the retries run in the process.
- **GCP**: Pub/Sub topics and a subscription per topic and group, ordered by default. A stop
  settles the message in hand as it ended (`WAIT`, not the library's `NACK` of everything), so a
  message handled to its end is never given back because of a stop. The library holds back no
  message for its flow control (`allowExcessMessages`, 2026-11-27, broker-326): one held there is
  never handed over once the subscription closes yet stays leased, so a stop that waits (`WAIT`)
  hung until the end of its extension (`@google-cloud/pubsub` 6.3.2). `maxMessages`
  (`concurrency`) stays the server's flow control.
- **Azure**: Service Bus topics and a subscription per topic named after the group, with sessions
  by default for the order of a key. Locks are renewed while the tries in the process go on, so
  Service Bus never hands a message to another consumer meanwhile. The library tells nobody that a
  renewal failed, so the driver looks at the end of the lock each second and fences on it
  (`leaseLost`, 2026-12-25, broker-t618, broker-t619); it renews a session only for a time counted
  from its start, so a busy session is left after 30 minutes and taken again (broker-t620).
- AWS, GCP and Azure take their credentials from `@leyyo/cloud-aws`, `@leyyo/cloud-gcp` and
  `@leyyo/cloud-azure`: one set of fields and one resolver per cloud.

## 11. Decisions

1. **Brokers are a data-source area** (`dsr`, `prv.6.1`): named brokers (`main`, `events`,
   `audit`), several side by side, not one provider of the application.
2. **One base, the same behaviour on every driver** (2026-11-01): retries, dead letters, replay,
   timeouts and contexts live in `BrokerBase`; a driver only sends, consumes and maps its errors,
   and every driver passes the same `brokerSuite`, so what one promises is tested on each.
3. **Groups are `<service>.<purpose>`, broadcasts one group per instance** (`nam.9.6`, `nam.9.7`):
   the developer gives the purpose, the library adds the service and, for a broadcast, the pod's
   `HOSTNAME`, so shared and broadcast consumers are one flag apart and no one builds group names
   by hand or forgets the instance.
4. **A version in a topic only at its end, from `v2`** (`nam.9.2`, 2026-12-16): `dataVersion`
   travels in a header, so a breaking change of the payload usually keeps its topic. One that
   consumers cannot read side by side moves to `<topic>.v2`, `.v3`, ..., as the developer culture
   does (the user's decision); refusing it would push such a change into a new event name. `v0`, `v1` or a version elsewhere is warned about, not refused,
   so topics in use keep working.
5. **Retries in the process, dead letters on a topic**: the broker's own redrive is not used. A
   RabbitMQ group reads several topics, and a dead-letter exchange added later as a queue argument
   would fail every queue declared before it with `PRECONDITION_FAILED`; SQS queues have no
   `RedrivePolicy`, since the retries run in the process. Every driver moves a dead letter to
   `<topic>.dlq`, which `replay` reads.
6. **Two tries never overlap in a process**: a handler past its grace fails back to the driver
   instead of being retried here, since a promise cannot be cancelled.
7. **Redeliveries count as tries** (2026-11-26): a message that keeps coming back without being
   handled reaches the dead letters instead of looping for ever.
8. **A failed dead letter is kept** (2026-11-26): there is no further place to move it, and
   dropping it would lose it.
9. **A stop never dead-letters nor loses a message** (2026-11-24, the rule of every messaging
   area): the running try is aborted and the message comes again.
10. **Dead letters keep no credentials**: they live for days and go back to the topic on a replay.
11. **Baggage only from a trusted broker**: whoever can publish to a topic could set the context
    fields otherwise.
12. **Lazy open** (2026-11-27, broker-308, `dsr.3.8`): a broker without listeners opens on its
    first use and its driver loads its library then, so a publish-only pod that never publishes
    never connects nor loads the client; its config is still checked at start. `eager` and
    `BROKER_EAGER` bring the start-time open back where a late credential error matters more.
    **A behaviour change**: before it, a broker that was down or refused its credentials stopped
    the start (a required one) and so failed the rollout; now the start passes and the first
    publish fails. What replaces that signal: the `info` lines `connection left for its first use`
    at start and `connection opened on its first use` at the first open (`connections` of
    `@leyyo/core`), the failed call itself (`BrokerUnavailableError`, logged where it is handled,
    and `connection down` for an optional broker), and the check `broker-<name>`, which answers
    `UP` with `{ connection: 'idle' }` before the first use (readiness does not wait for a client
    the pod may never need) and pings the server afterwards like any other. A service that must
    not roll out with a broken broker sets `eager: true` (or `BROKER_EAGER=true`).
13. **The cloud SDKs only from `/sdk`** (2026-11-27): importing a driver loads no SDK. This was
    breaking: a project that imported `sns`, `sqs`, `pubsub` or `serviceBus` from the main entry
    imports it from `/sdk`.
14. **The memory broker is eager by default** (2026-11-27, `defaultEager`): it loads nothing, so a
    test finds it open right after the start.
15. **Listeners can be held back** (2026-11-27): one image runs web pods without consumers
    (`BROKER_LISTENERS=off`), which never join a group and take no partitions, and worker pods with
    them.
16. **Connection fields are sealed** (2026-11-14, `dsr.9.1`): a value pushed while running cannot
    swap the connection under the running consumers; tuning fields stay open.
17. **The grace is 5 % of the timeout, at least 1 s** (2026-11-16, every messaging area): 10 %
    would push the defaults (4 tries of 60 s) past Kafka's poll interval of 300 s.
18. **A lazy listener subscribes at start** (2026-11-27): only its class is deferred, not its
    consumer, so the group exists, the partitions are assigned and no message is missed while the
    class is not loaded; the topics and options are therefore declared in `listeners.lazy`, read
    without importing the class, and a load that fails is a failed try like any other, never a
    stopped consumer.
19. **Not here** (2026-11-07): ActiveMQ (JMS-era, no use yet), Pulsar (heavy to run, no use yet),
    Redis Streams (Redis is a cache without a disk, `cas.1.3`). Job queues are leyyo/queue-mono,
    MQTT leyyo/mqtt-mono; leyyo/pubsub-mono handed the clouds over on 2026-11-07, since they keep
    and acknowledge messages.
20. **A `@Lazy()` listener keeps its declaration on its class** (2026-11-27, common-1475): its
    record, written by `leyyo extract` from the class, is read at start instead of the class, so the
    listener is declared once, where an eager one is, and subscribed like a `listeners.lazy` one.
    A record that no longer fits its class is a warning, not a failure, and a message of a topic
    the class dropped goes to the dead letters, so nothing is acknowledged unhandled; a class with
    both a record and `listeners.lazy` stops the start, since a listener has one consumer.
21. **An isolated worker publishes through the main thread** (2026-11-28, common-1463): in an
    isolated worker of `@leyyo/core` a publish (`@Publish`, `publish`, `publishMany`) goes to the
    main thread's broker of the same name through `isolated.relay` (`leyyo.broker.publish`), and
    `BrokerHost` opens nothing there, so the worker publishes as it would on the main thread. A
    connection of its own in the worker would cost its start on every run, add a client to the
    server per worker alive, and make a second copy of the headers, metrics and policies; the relay
    costs about 30 to 35 µs a publish (`bench/relay.bench.ts` of the base, 2026-12-16) against the tens of milliseconds a worker costs anyway. The data
    crosses as the JSON the connection would send, not as a structured clone, which would drop the
    methods of a class (a `toJSON`). The calls are made on the main thread in the order of the
    worker, in the context of its call. A publish the main thread began is not stopped by an
    abort of the worker's call, since it may already be on the wire. Since 2026-12-02
    (common-1683, the user's decisions) `ensureTopics` and `replay` are relayed too
    (`leyyo.broker.ensure-topics`, `leyyo.broker.replay`), and `brokers.get(name)` in a worker
    answers a broker that stands for the main thread's of the name and opens nothing, so code
    written for the main thread runs in a worker as it is; the relay handlers never pass the abort
    of the worker's call into the call they run.
22. **Messages pushed by a platform** (2026-11-28, broker-30): where a platform hands the
    messages over (an edge queue consumer, a function triggered by a topic, a push subscription),
    a listener of `mode: 'push'` starts no consumer of the driver and opens nothing at start; the
    host passes the platform's messages to `listeners.deliver(...)`, which runs them through the
    same `@OnEvent` methods as pulled ones and answers a `DeliveryOutcome` per message. Retries
    default to `single-try`: the platform already keeps the message and redelivers it, so waiting
    here would hold the platform's lease (and an edge invocation's time) for nothing; a failed try
    is given back with the wait the process would have made, and the platform's `deliveryCount`
    counts the tries, so the dead letters come after the same `retries + 1` tries as for a pulled
    message. `in-process` stays for a platform that delivers once. `WireMessage` and
    `DeliveryOutcome` are stable public contracts, since hosts outside this repository build and
    read them. A batch runs in order, as a consumer of the driver keeps the order of a key. A
    broadcast is never pushed (a platform hands a message to one place), and Leyyo's own topics
    stay pulled. Queue's `workers.deliver` (leyyo/queue-mono) is the same shape for jobs.
23. **An isolated listener runs each message in a worker** (2026-12-02, common-1682): a listener
    marked `@Lazy() @Isolated()` is subscribed from its record on the main thread and runs every
    message in a worker thread of its own through the invoker `leyyo.broker.event`, as queue's
    `@Lazy() @Isolated()` workers run their jobs (`leyyo.queue.job`). The main thread keeps the
    consumer, the retries and the dead letters, so the worker only runs the method; the message's
    signal aborts the worker. It is opt-in per class: a message costs 80-170 ms of worker start,
    worth it only for a rare heavy message whose imports should not stay in every pod.
24. **A deadline per message, dropped as `expired` once passed** (2026-12-19, changed 2026-12-23, server-441): a publish may
    give its message a `deadline`, a time written to the `Deadline` header
    (`callDeadline.toMessage` of `@leyyo/core`). A time, not a time left: a message waits in the
    broker for a time nobody knows when it is written, so `Request-Timeout` read at delivery would
    grow by the wait. It is given per publish and never taken from the publishing call's deadline,
    since an event published by a request is meant to outlive it. The base writes it in `_wire`
    and reads it in `_consume` before every try and in `_inEvent` for the context of the try, so
    every driver and a pushed message get it without code of their own; drivers only pass headers
    through, which `brokerSuite` proves on each (broker-t474, broker-t475). A message past it is
    not run, not tried again and not dead-lettered: `_consume` ends it as `expired`, a
    `ConsumeResult` every driver acknowledges like `ok`, with one warning (`_expired`: the tries
    it had, the failure of its last try) and the result `expired` of
    `broker_messages_consumed_total`, without a duration; its event is marked finished in the
    ledger. From 2026-12-19 to 2026-12-23 it went to `<topic>.dlq` as `BrokerDeadlinePassedError`
    instead, the way of every message the base refuses untried. The user decided one rule for
    every transport (2026-12-23): a late message is acknowledged, logged once and counted as
    `expired`, as in mqtt and pubsub (queue keeps `failed` with `QueueJobExpiredError`, since a
    job needs a final state). Nobody waits for the work of a late message, so a dead letter of it
    is only a letter to delete, and where late messages are many (offers, live prices) they would
    bury the real failures; the count stays visible in the metric. The error class was removed
    with it: nothing throws or reports it. The deadline is checked before a try only: a try that
    began in time ends by `handlerTimeoutMs`, and its handler reads `callDeadline.signal` when it
    wants to stop at the deadline. A message that failed in time is still a dead letter, read
    whatever its deadline. A replay follows the same rule for a dead letter that is late by then:
    moved, the consumer would only drop it, so the replay acknowledges it off `<topic>.dlq`
    itself, with the same warning and count (on `<topic>.dlq`), and tells it in `expired` of its
    answer. The earlier replay put such a letter back with a `dlq-replay` header and ended when
    it met its own; both are gone.
25. **The inbox is the broker's own ledger, not `@Idempotent`** (2026-12-23, broker-433, decided
    by proposal): a consumer drops the second copy of a message by the `event-id` of its envelope
    and its group in a ledger of the broker (`BrokerEventLedger`: `claim`, `isFinished`, `finish`, `release`),
    never through `@Idempotent` of `@leyyo/caller-idempotency`. The key is in the envelope, not
    in the data, which is where `@Idempotent` reads it; a consumer must not need leyyo/caller-mono;
    and the two answer different questions: `@Idempotent` keeps an answer and replays it to a
    caller, an inbox keeps nothing but "done" and only drops. Most of it was there since
    outbox-65 (the claim before the first try, the release of a message that comes again, the
    window, the memory and cache ledgers, the `duplicate` count); what was missing was a place
    for a store of the service's own, so `brokerEventLedgers.attach(broker, ledger)` takes any
    `BrokerEventLedger` and wins over the cache. The ledgers are kept by the name of their
    broker, not by a name of their own: a broker has one inbox, and no option has to name it.
    **What it guarantees.** Delivery stays at least once; the ledger narrows the copies and never
    makes exactly-once. Memory drops the copies one pod sees and forgets at a restart; a cache
    drops them across pods and forgets when it loses its keys; a database keeps the window over
    restarts. On every one a copy runs again past the window, after a handler that outran its
    claim, and when the pod died between the handler and the finish. Losing the ledger loses no
    message (a copy runs again), so a cache alone is allowed here: `cas.1.3` forbids it as the
    only place of data that must survive, and a window of handled ids is not such data. For the
    same reason a memory ledger needs no stated reason outside development, unlike the memory
    stores of `docs/stores.md` of leyyo/common-mono, which lose work. A claim that fails gives
    the message back, since running it unasked could run it twice; a finish that fails leaves it
    settled and warns. The base does not write the ledger in the handler's transaction (it has
    none): a handler whose effect and "done" must commit together keeps its own table of handled
    ids. The records backend and the shared suite left for later here are decision 26.
26. **The inbox on the records, and one suite for every ledger** (2026-12-23, broker-503; the
    choices below are the agent's own, taken while building it). `ledgerSuite` of
    `@leyyo/broker-testing` pins the contract of `BrokerEventLedger` (broker-t504 to broker-t510):
    of many claims of an event at once one gets the token, also of an ended hold; a hold blocks
    until `holdMs` passed; a release frees only its own token; a finished event blocks for
    `windowMs` and is never freed by the claim that ran it; topics, groups and events never meet.
    It takes a clock to move (`advance`) or waits, and event ids of its own per test, so a ledger
    on a shared database needs no emptying. The memory and cache ledgers passed it unchanged.
    `@leyyo/broker-records` (`workspaces/records`, the package name of the `-records` backends of
    `docs/stores.md` of leyyo/common-mono; the setup is `BrokerInboxRecords`, named by its
    broker, since a broker has one inbox) keeps an event of a group as one record of
    `broker.inbox`:
    - **Nothing the records contract lacked.** The atomic insert-if-absent with an expiry is
      `insertIfAbsent` on a collection with a TTL field (an ended record is removed at its
      revision first, then the insert decides); the delete-if-equal is `get` and `remove` at the
      revision read, a compare-and-set of the store. No step reads and then writes unguarded.
    - **The key is a SHA-256** of `[topic, group, eventId]`: the names together may pass the 250
      bytes of a record key, and no separator is safe inside them; the body keeps the three for a
      look at the table.
    - **Expiry is the stored `expiresAt`**, by the store's clock, read as absent at once; the
      ended records are removed on a claim, at most once per `expireEveryMs` (10 minutes), in the
      background, never awaited by the message. No timer and no loop host: the ledger contract
      has no start or stop, and a consumer without messages adds no records. `expire()` is there
      for a cron.
    - **The store is found at the first message**, not at attach (`open()` is remembered, a
      failed one tried again): the contract has no open, and a claim that fails gives the message
      back, so a missing collection in production stops no start and runs no message unasked.
    - **`ephemeral` durability**: losing the inbox loses no message, so a store that may lose its
      records is taken, as a cache is.
    - The cache ledger's key joins the names with `:`; an event id or a group containing `:`
      could in theory meet another event there. Left as it is (keys in use); the records key
      cannot.
27. **A schema registry: JSON Schema over the Confluent API, the id in a header** (2026-12-23,
    broker-11; scope and choices decided by Claude's proposal, to be confirmed by the user).
    `@leyyo/broker-schema-registry` (experimental, 0.1.0) registers the schema of every event,
    writes its id into each message and lets a consumer check payloads against it.
    - **Scope of the round.** The Confluent Schema Registry REST API, which Apicurio Registry
      serves too (`/apis/ccompat/v7`), as do Redpanda and Karapace. AWS Glue has another API and
      is left out. JSON Schema only: the DTOs are classes of `@leyyo/core` (not zod schemas, as
      the task's wording assumed), and `@leyyo/doc` already turns them into JSON Schema for
      OpenAPI and AsyncAPI, so the registry gets the same schema from the same source of truth.
      Avro and Protobuf need a mapping from the DTO that loses what they cannot say (lengths,
      patterns, formats, unions told apart by a field) and a binary payload no driver carries
      (`WireMessage.value` is a text); left for later.
    - **A seam in the base, not code in the drivers.** `BrokerPayloadCheck` (`prepare`,
      `outgoing`, `incoming`) per broker name in `brokerPayloadChecks`, shaped like
      `brokerEventLedgers`. The base had no place between a publish and the wire or between the
      wire and the handler; a wrapper around `publish` would have missed the `@Publish` methods
      and the isolated workers. The base knows nothing of registries.
    - **The id travels in the `schema-id` header, not in the Confluent wire format.** Weighed:
      the wire format (a magic byte and four bytes of id in front of the payload) is what
      Confluent's deserializers read, so non-Leyyo Kafka consumers built on them would understand
      the messages. But it changes the bytes of the payload on every transport (RabbitMQ, NATS,
      SNS/SQS, Pub/Sub and Service Bus consumers read plain JSON today), breaks CloudEvents
      structured mode, the dead letters and their replay for anyone reading them as JSON, and
      needs binary values that `WireMessage` does not have. A header costs none of that, works
      the same on all six drivers, and a consumer that ignores it loses nothing. The wire format
      stays possible later as an option of the Kafka driver, once values may be bytes.
    - **Subjects.** `<topic>-value` (Confluent's `TopicNameStrategy`) for data version 1,
      `<topic>.v<n>-value` for a later one: a new `dataVersion` is a breaking change by
      definition (decision 4), which the subject of the first version would refuse under any
      compatibility mode; `subjectOf` in code renames them.
    - **Registered at start, by default.** A schema the registry refuses (409) ends the start
      with `BrokerSchemaIncompatibleError`: a build that breaks its consumers never publishes.
      A registry that is unreachable does not end the start, as a broker that is down does not
      since broker-308; the event is registered by its first publish, which fails with
      `BrokerSchemaRegistryUnavailableError` and sends nothing until then. A message of a
      declared event never goes without its id; a kept id needs no registry. Weighed against
      registering only in a pipeline: the default must work without a pipeline step, and the
      registry's own compatibility mode is the guard either way. `shouldRegister: false` with
      `leyyo run broker.schema-check --register` is there for services that get no write grant.
    - **The check before a deploy is a task**, `broker.schema-check`, defined with
      `tasks.define` like `broker.replay` (the `@Command` decorator of the core is not what this
      repository uses for its tasks), over `SchemaRegistryCheck.compatibility(...)`.
    - **Validation on the consumer is opt-in** (`shouldValidate`), since the handler's `@Input`
      already checks the payload against the reader's DTO, and it costs a read per new id. The
      JSON Schema read from the registry is turned into a validator by `z.fromJSONSchema` of
      `@leyyo/rule-zod` (zod 4), so no second validation library enters (`ajv` is banned by the
      `zod` rule) and a failing payload is the `ValidationError` of `@leyyo/core`, which the
      base already sends to the dead letters untried. An unknown id, a schema that is not JSON
      and an invalid id are errors of their own, final too; only the registry being down (503)
      is a failed try. Unknown ids are remembered for 5 minutes (the negative cache of `cas`),
      schemas by id up to `maxSchemas`.
    - **The class of the payload is written at the root of the schema.** `SchemaBuilder` refers
      to it (`$ref` to `$defs/<name>`); Apicurio Registry 3.4.1 then answered
      `is_compatible: true` for a changed DTO whose class had another name, since it compares
      definition by definition. With the root inlined the name of the class is not in the
      schema. Nested DTOs stay named definitions; renaming one still hides its changes from
      such a registry (in the README's edge cases).
    - **Whether a subject is new is asked from its versions**, not from the comparison: for an
      unknown subject both Confluent's registry (8.4.1, run 2026-12-24) and Apicurio's answer the
      comparison with `is_compatible: true`; a 404 is taken too.
    - **HTTP through `@leyyo/http`**, as `@leyyo/protect-vault` does: an own `HttpClient` from
      `BROKER_SCHEMA_REGISTRY_URL` with Basic credentials (`basicAuth`) or a bearer token (a
      `signer`, since `tokenProvider` is for services of the same system), `audience: 'external'`
      so none of the call's context reaches the registry, or the application's own client by
      name. Error answers are read with `shouldReturnErrorStatus`, so the registry's 404 and 409
      become the package's own classes and no body of an answer reaches a log.
    - **Not done.** Avro, Protobuf, the wire format, Glue, schema references, a health check and
      metrics of its own, a registration by `leyyo-build` at build time, Confluent's own registry
      as a test server (the fake follows its documented answers).
28. **A broker attached after the host's bootstrap hook joins as it is attached** (2026-12-23,
    record-39; the agent's own decision, after the same fix in the record, SQL, cache, document
    and search hosts). Before, such a broker was never known to `connections`, had no health
    check, never opened when eager, and a `@Listener` or `@Producer` class that named it stopped
    the start with `leyyo.broker.not-found` at the host's bootstrap hook, so attaching in an
    application's own hook needed `before: [BrokerHost]`.
    - **The watch.** The pool tells the host of every attach through its own watch,
      `brokers.$leyyo.watch` (watched from the moment the host took its list until its shutdown
      hook, and ended by `brokers.$testReset()`). Since 2026-12-23 it is the one helper of
      `@leyyo/core` 2.0.269 (`createAttachWatch`), which also keeps the late work of the start
      (`begin`, `late`, `settle`); the host's own copy and its `_late` / `_isStarting` fields are
      gone, the behaviour is the same. In the attach
      itself the host registers the broker with `connections` (not eager yet, since its config is
      not read) and its health check, so its first publish opens it (`ensureOpen`, one shared
      open) whichever hook uses it first.
    - **The rest in the background**, one microtask later (`_joinLate`), so a payload check or an
      event ledger attached right after `.attach()` is there: the config read, `listeners
.prepareLate(name)`, `connections.start` (a listener or `eager` opens it), `producers
.declare(container, name)`, the payload check's `prepare` (once per start and name; the
      host remembers the names it told). The order is the one of bootstrap: the listeners first,
      since they decide the open.
    - **`connectLate`**, a hook of `ready` and of `verify` (after every ready hook), waits for
      them and throws the first failure: a `ConfigLoadError`, the broker's own error of a failed
      open, a refused declaration (`leyyo.core.messaging.not-allowed`, `inbound-on-outbound`,
      `request-inbound`) or what a payload check rejects with. `BrokerHost.connect()` (the start
      outside a lifecycle) runs it between bootstrap and serve. After `verify` nothing waits: a
      failure is logged as an error (`A broker attached after the start failed`).
    - **A setup left without `.attach()` is waited for too** (2026-12-23, broker-t544). The
      last check of `connectLate` at `verify` reads the pool, and a read attaches the setups left
      without `.attach()`; such a broker joined as a late one after the host had stopped waiting,
      so a wrong config or a failed open of it was dropped silently and the start passed. The
      host now waits again after the check (`settle(false)`, the check, `settle()`), and the
      start fails with its error like any other late one.
    - **Listeners are prepared once, globally; only their assignment to a broker is per broker.**
      `listeners.prepare` still compiles every listener class of the container at bootstrap
      (topics, duplicate checks, lazy records). What moved is the last step: a compiled listener
      whose broker is not attached is kept (`listeners.unattached()`) instead of refused, and
      `prepareLate(broker)` runs that step (the user of the connection, inbound or held back)
      when the broker comes; the serve hook's `mount` subscribes it with the others.
      `producers.declare` takes a broker name the same way, and the host declares broker by
      broker.
    - **A broker that never comes still stops the start**, with the same
      `leyyo.broker.not-found`: `connectLate` at `verify` asks the pool for every name in
      `listeners.unattached()` and `producers.brokers(container)`, and `listeners.mount` refuses
      to subscribe anything while one is left (for a caller without the host). What changed is
      the stage: `verify` instead of `bootstrap`, so a ready hook runs before the refusal. The
      alternative, keeping the refusal at bootstrap, would have made a late broker with decorated
      listeners impossible, which is the case this item is about.
    - **The limit.** After `verify` no prepared listener is left, so a broker attached while the
      application runs joins without `@Listener` or `@Producer` classes (it is opened, checked
      and closed; `subscribe` and `publish` work on it). Starting decorated listeners for it
      would need the start to pass with listeners that may never get a broker, which hides a
      typo in a broker name; not done. A lazy listener declared after the start stays refused
      (`leyyo.broker.lazy-after-start`).
    - **Shutdown.** The watch ends, `listeners.stop()` stops every subscription (late ones are in
      the same list) and every attached broker closes, late ones included; one attached after it
      is not opened.
    - **Not done here:** the same trap in pubsub-mono, queue-mono and mqtt-mono (their hosts
      prepare subscribers, workers and publishers only in the bootstrap hook too), and the shared
      helper in `@leyyo/core` that record-39 names.
29. **The schema registry, second round: safety, health, metrics, name-free schemas and the
    Confluent wire format on Kafka** (2026-12-23, broker-11; decided by proposal, by the session
    that works the todo, not by the user yet).
    - **A foreign id is refused.** Until now a consumer with `shouldValidate` read the schema of
      whatever id a message carried and checked the payload against it: an id of another event
      passed when the payload happened to fit, and `{}` of any subject passed everything. Now
      the schema of the id must be held by the subject of the message's topic and data version
      (`GET /schemas/ids/{id}/subjects`), else `BrokerSchemaForeignError` (422, one class with
      `topic`, `subject`, `schemaId`; final, so to the dead letters untried). Kept per id; an id
      found outside the subject is asked about again after 5 minutes (the negative cache of
      `cas`), since the same schema may be registered under the subject later; the id the
      service itself registered for the event is not asked about. It is part of `shouldValidate`,
      not an option of its own: a check against "some schema" is not the check the option names.
      Cost: one more call per new id, none per message.
    - **A payload is checked before it is sent.** `outgoing` validates the payload of a declared
      event against the service's own schema (`z.fromJSONSchema`, made once per event at its
      first publish), in its JSON form, before the id is asked: a wrong payload never leaves and
      costs no call. On by default (`shouldValidateOutgoing`), since `broker.publish` of an
      event declared with `.event(...)` had no check at all. The seam (`BrokerCheckedPayload`)
      does not say whether a `@Publish` method already checked the payload, so those are checked
      twice (until decision 30); telling them apart would put a registry concern into the base. Measured: about
      2 µs per message for a 190-byte payload, 2 ms once per event.
    - **Health: not critical, so DEGRADED and never DOWN.** `broker-schema-registry-<name>` asks
      `GET /schemas/types`. A registry that does not answer makes the check `DOWN`, which for a
      check that is not critical makes the service `DEGRADED`: still ready. The details say
      `canPublish` (every declared event has its id kept, so publishing needs no call). Weighed:
      making it critical while an event has no id. Not done: readiness `DOWN` takes every pod out
      of the traffic for a failure that only fails the publishes of the events without an id,
      and the broker's own check is not critical either. The health service knows `UP` and
      `DOWN` per check, so "degraded" is said by the service's status, not the check's.
    - **Metrics** by `nam.10`: `broker_schema_registry_registrations_total`, `_lookups_total`,
      `_cache_hits_total`, `_failures_total` and `_request_duration_seconds`, with the broker,
      the call and a kind as labels; no topic, subject or id (subjects grow with the topics).
    - **No class name in a schema.** Decision 27 left nested DTOs as named definitions, so a
      renamed nested class was a new schema, and Apicurio missed what changed inside it. The
      registry's means were tried on Apicurio Registry 3.4.1 first: it gives two texts that
      differ only in key order one id with or without `normalize=true`, but a renamed `$defs`
      entry got a new id and no match on lookup with `normalize=true`; a reference
      (`references`, taken by its `ccompat` API) names its target by subject, which a rename
      changes as well. So the schema is made name-free on our side: `SchemaInliner` writes every
      class where it is used; only a class that holds itself stays a definition, named `def1`,
      `def2`, ... by the order it is met. Weighed against renaming the definitions by position
      only: a new nested class would shift the names, and a registry that compares definition by
      definition would then compare two different classes. The cost is a longer text for a class
      used in several places, and one new (compatible) version of every subject registered
      before. `normalize=true` is sent on register and lookup always: Confluent's registry then
      compares canonical forms; registries that do not know the parameter ignore it.
    - **The Confluent wire format, in the Kafka driver only** (`shouldFrameSchemaId`). Decision
      27 tied it to a binary `WireMessage.value`. It needs none for JSON Schema: behind the magic
      byte and the four bytes of the id the payload is the JSON text itself, so the driver moves
      the id between the `schema-id` header and the front of the value in `send` and in its
      partition reader, and everything above it still sees a text and a header. The base, the
      other five drivers, `BrokerMemory`, the relay of the isolated workers and the dead letters
      are unchanged (a dead letter is framed again by the same `send`). Off by default: on, every
      reader of the topic must know the format. Refused: a CloudEvent in structured mode (its
      value is the envelope) and an id outside 1 to 2147483647. A binary value is still what
      Avro and Protobuf would need.
    - **Left for later:** Avro and Protobuf, AWS Glue, registration by `leyyo-build` at build
      time, a run against Confluent's own registry and its own serializers, a registry with
      authentication.
30. **The schema registry, third round: the health check stays not critical, a `@Publish`
    payload is checked once** (2026-12-23, broker-11; both decided by proposal (2026-12-23), by
    the session that works the todo, not by the user yet, so the user can reverse them).
    - **The health check `broker-schema-registry-<name>` stays never critical** (decided by
      proposal (2026-12-23)). A registry that is down must not take a pod out of rotation while
      kept ids still let it publish: readiness is per pod, not per event, so `DOWN` would stop
      the events that need no registry together with the ones that do, and every pod at once,
      since they all ask the same registry. A declared event without a kept id fails its own
      publish with its own error instead, `BrokerSchemaRegistryUnavailableError` (503): its
      message names the registry of the broker and the call ("The schema registry of the main
      broker is unavailable (register)"; a caller reads it without the name), its params the topic and the subject. Nothing was missing in
      the code; broker-t563 now holds the text and the params. To reverse: `critical` of the
      check in `BrokerSchemaRegistry.attach()`, as a function of `canPublish`.
    - **A payload a `@Publish` method checked is not checked again by the registry** (decided by
      proposal (2026-12-23)). Decision 29 left it out since the seam did not say who had checked.
      Now `BrokerCheckedPayload.checkedType` says it: the type the method checked the data
      against, which is the `type` of its `BrokerPublishedEvent`. The registry skips its own
      check when that type is one the schema of the event was made from (`Declared.types`); a
      method without a type, or an event whose schema comes from another type, is checked as
      before. The base still knows nothing of registries: it says a fact about the publish.
    - **Not forgeable.** The mark is not a field of `PublishInput`. The `@Publish` method records
      the input object it builds in `checkedInputs` (`src/checked-inputs.ts`, a `WeakMap` by
      identity, not exported from the package), and `_brokerPublish` asks that record. The input
      object is made inside the method and handed to the broker only, so no caller holds it; an
      object a caller passes to `publish` or `publishMany`, with whatever fields, is not in the
      record (broker-t564). The data a method checked, published again by hand, is a plain
      publish.
    - **Not stale.** A payload changed after the check must not skip. Weighed: a deep freeze of
      the data (it would freeze the caller's own nested objects where `parseInput` passes them
      through, and costs a walk per message), a hash of the JSON (the cost the skip is meant to
      save), or the order of the calls. The order is enough: the method's `parseInput`, the
      broker's `publish` and `_wire`, which writes the JSON text of the message, run in one
      synchronous turn; the check's `outgoing` is awaited only after the text exists. So no code
      of the caller runs between the check and the bytes, and what is sent is what was checked,
      whatever happens to the object later (broker-t565); skipping judges the sent text better
      than a second look at the object after an await would. The marked input is frozen
      (shallow) so its `data` cannot be exchanged. A publish relayed from an isolated worker
      crosses as a copy: the main thread's record does not know it, and the registry checks it.
    - **What the skip trusts.** The two checks are not the same code: `@Input` runs the DTO's
      rules, the registry's check runs the JSON Schema `@leyyo/doc` writes from the same DTO.
      What `@Input` lets through is sent in the form it cast it to, and that form fits the
      schema (broker-t567: a number given for a text is sent as the text). A rule the DTO lacks
      but its schema has would no longer stop a `@Publish` payload at the publisher; a consumer
      with `shouldValidate` still refuses it. Such a difference is a defect of the mapping, to be
      fixed there, and `@Publish` methods were in this state before round two as well.
    - **Measured** (`workspaces/schema-registry/bench/outgoing.bench.ts`, not in the base: the
      base cannot depend on the registry package; memory broker, a 222-byte payload, 5000
      publishes a round, 15 rounds, two runs each; Apple M3 Max, Node.js 26.12.1, 2026-12-23): a
      `@Publish` call with the registry's check on took 48.8 to 50.1 ms a round before (about
      9.9 µs a call) and takes 30.4 to 30.6 ms now (about 6.1 µs), the same as with
      `shouldValidateOutgoing: false` (30.2 to 31.0 ms); 3.8 µs a message saved, 38 %. For
      comparison: `@Publish` without a registry 26.6 to 27.6 ms, a plain `broker.publish` with
      the check 24.6 to 25.7 ms.
    - **The producers section of the `@leyyo/broker` README** now says what holds since cli-884
      (pubsub-mono, decision 22 there): nothing in this package takes a brand off, a method
      names `Unbranded<Dto>` of `@leyyo/rule-types` itself; the package neither depends on it
      nor re-exports it, and has no test of the type (its tests are in leyyo/http-mono).
    - **Left for later:** Avro and Protobuf, AWS Glue, registration by `leyyo-build` at build
      time, a run against Confluent's own registry and its own serializers, a registry with real
      authentication. The generated lists of the Kafka README (`lists:start`) still lack
      `BROKER_KAFKA_SHOULD_FRAME_SCHEMA_ID` and other keys: no command that writes that block
      was found (the leyyo CLI, `leyyo-build`, the `commands/` folders), and a generated block
      is not edited by hand. `leyyo.since.json` of both packages is written by
      `leyyo-build manifest` in `npm run build` and was current.

31. **Binary payloads, Avro and Protobuf, AWS Glue, a piece for the build** (broker-11, fourth
    round, 2026-12-24; every decision here is by proposal, taken by the agent that built it).
    - **`WireMessage.value` is a text or bytes.** Before, five drivers turned bytes into text both
      ways. Kafka, RabbitMQ, NATS, Pub/Sub and Service Bus have libraries that take bytes and now
      carry them; SNS `Message` and the SQS body are text, so AWS refuses
      (`leyyo.broker.unsupported-bytes`), at start and at the publish. Base64 there was weighed and
      left out: no other reader of the format expects it, so it would be a private encoding made
      silently. The memory broker keeps the message as it is. The records package carries no
      values, and an outbox (leyyo/outbox-mono) stores JSON and publishes through the broker,
      which encodes then. An isolated worker relays before the check, so the main thread encodes.
    - **Telling bytes from text** is by the first byte, not by a header: a control character other
      than tab, LF and CR. No JSON text begins so (RFC 8259), and both wire formats do (0 and 3). A
      header would miss the messages of other producers. A payload check must therefore put such a
      byte first.
      What follows the id of a framed Kafka value (`shouldFrameSchemaId`) has no such byte: found
      2026-12-24 with Confluent's own Avro serializer, whose record began with the length of a text
      (6 is a form feed, 5 a line feed) or was one integer (25 is the text `2`), so it went to the
      dead letters or was read as a number. With a payload check that reads bytes, only an object or
      a list is taken as JSON there; everything else is left to the check, which has the schema of
      the id (broker-t589; both ways with Confluent's serializers: broker-t588).
    - **The seam** is `BrokerPayloadCheck.binary` (`has`, `encode`, `decode`), optional, so a check
      that knows JSON only is unchanged. A JSON publish pays one property read and one map lookup.
      Measured (memory broker, `broker.publish`, 4000 publishes a round, the best of 10 rounds,
      three runs each, alternating, built packages; Apple M3 Max, Node.js 26.12.1, a loaded
      machine, 2026-12-24): without a registry 1.24 to 1.29 µs before and 1.20 to 1.25 µs after,
      with one 4.82 to 4.92 µs before and 4.80 to 5.05 µs after: no difference beyond the noise.
    - **One source: the JSON Schema of the DTO**, inlined as before, read into a shape (text,
      integer, number, boolean, list, map, record), from which both schemas are written. A second
      reader of the DTO's metadata would drift from the first. What the shape cannot hold is
      refused with the path of the field (`leyyo.broker.schema.unmapped-field`), at start.
      `T | null | undefined` is refused in both: the two would be one value.
    - **avsc and protobufjs**, optional peers of this package, loaded on first use (npm registry,
      2026-12-23). avsc 5.7.9: MIT, no dependencies, 264 kB, 3.6 million downloads a week; avro-js
      has 181 thousand. protobufjs 8.8.1: BSD-3-Clause, 142 million a week, one dependency
      (`long`); `@bufbuild/protobuf` (48 million, used by leyyo/grpc-mono) does not parse `.proto`
      text, which is what registries keep. `@confluentinc/schemaregistry` was left out: it brings
      `ajv`, `axios` and the SDKs of four clouds. The cost of both: they make code from text.
    - **`PayloadFitter`** stands before the encoders. protobufjs and avsc drop an undeclared field
      without a word, and avsc refuses 2^53 - 1 with a native error; here each is an error of the
      package with the path.
    - **Protobuf field numbers come from the name** (FNV-1a, 1 to 2^25 - 1), not from the order of
      the fields. By order, a field added in the middle of a DTO renumbers the ones after it, and a
      consumer with generated classes then reads one field as another. The cost is a tag of up to
      four bytes instead of one; `fieldNumberOf` gives small numbers where it matters.
    - **A payload is read with the writer's schema only.** Avro's resolution onto the reader's
      schema would need the consumer's DTO as an Avro schema; `@Input` does that work already.
    - **AWS Glue** is another entry (`/glue`), so its config, which needs `@leyyo/cloud-aws`, loads
      only where it is used. The check talks to `SchemaRegistryApi`, one implementation per
      registry. Glue has no comparison without a registration, so `compatibility` is refused by
      name (`leyyo.broker.schema.no-comparison`) rather than answered with a guess. The wire format
      follows the source of the serializers of AWS (`SerializationDataEncoder`,
      `MessageIndexFinder`, `ProtobufWireFormatEncoder`), read on 2026-12-24.
    - **The build**: `schemaRegistryBuild.run({ broker, mode })` answers values and prints nothing;
      the task `leyyo run broker.schema-files` writes its schemas to files (broker-t587) and
      `broker.schema-check` compares and registers. They are tasks of the application, not commands
      of `leyyo-build`: the events and the registry's setup exist only once its modules are loaded
      with its config, which `leyyo run` does and a build tool would have to repeat.
    - **Verified** on Apicurio Registry 3.4.1 (register, look up, read, compare and refuse, Avro and
      Protobuf, broker-t580), Apache Kafka (broker-t585 and the shared broker-t572), NATS, RabbitMQ
      and the Pub/Sub emulator (broker-t572). Service Bus and SNS/SQS without a server (the
      `ly-localstack` container ends at its start: its image asks for a license now), Glue with
      the real SDK against a fake.
      Since 2026-12-24 also on Confluent Schema Registry 8.4.1 with HTTP Basic (the whole live suite)
      and with its own Java serializers and deserializers, both ways, for the three formats
      (broker-t588).
    - **Left for later:** a run against AWS Glue.
32. **A copy of an event another delivery holds is never acknowledged** (2026-12-24, decided by the
    user after an audit): the inbox used to acknowledge a copy whether its event was finished or
    still held. When the holder then died, the broker had no copy left and the message was lost,
    although nothing had failed. Now only a finished event drops its copy. `claim` answers
    `undefined` for both, so the ledger got `isFinished`, required: a ledger without it could not
    be told apart from one that loses messages.
    - **A pulled copy waits in its delivery** (asked again after 100 ms, doubled up to 2 s), at
      most as long as a claim lasts. Giving it back instead would count as a delivery, and the
      server's count sends a message to the dead letters after `retries + 1` of them: a copy of a
      long handler, or of a dead pod, would end there unrun. The price is that the consumer takes
      nothing behind it meanwhile, up to `maxHandlingMs` after a pod died.
    - **A copy that got its claim late may outrun the lock of the server**, which covers
      `maxHandlingMs`, not the wait before it. The next copy then waits for this one, so no
      message is lost and none runs twice; the locks are not made longer for it.
    - **A pushed copy is given back** with `retryDelayMs`, the longest a claim lasts: a platform
      bills and bounds the time of a call. It uses up one delivery, so a pushed listener with
      `retries: 0` still sends such a copy to the dead letters.
33. **What a payload check could not ask is not the message's fault** (2026-12-25,
    broker-mono-schema-registry-1): `BrokerPayloadCheck.isSetupFailure` tells refused credentials and
    a developer error from a payload that breaks its schema. The message waits in its delivery with
    the waits of the tries, spends none, and is given back (`kept`) one try before the driver's lock
    ends (broker-t604).
    - **Deliveries it was given back for** are forgiven for twice `maxHandlingMs` after the last
      such failure, so it still gets a try; the time is of the process, so a pod started since
      counts them. Forgiving every message past the limit instead would take away the guard
      against a message that kills its pod.
    - **A registry that is down (503) stays as it was**: a failed try, then the dead letters.
    - **A refusal of one schema id is the message's fault only when that is sure** (broker-t608,
      broker-t614): held, it blocks its partition; dead-lettered by mistake, it empties the topic, so
      in doubt it is held. A 401 always holds; a 403 is asked again, then two witnesses must answer:
      another schema the process has read, and the subject of the topic. A process that has read
      none takes a schema of the topic itself, read by its id: the one the service registered, else
      the latest version of the subject; a subject without any schema (404) is an answer as
      well, the id is not one of it (broker-t616, broker-t617). The subject alone does not
      tell (credentials may look names up and read no schema), nor does `ping` (`GET /schemas/types`
      is open to credentials without any grant).
34. **A client that reconnects by itself still says the broker is down** (2026-12-25,
    broker-mono-kafka-1, broker-mono-nats-1): the drivers kept "connected" through an outage, so an
    optional broker held every publish until its time ran out and nothing was logged.
    - **NATS** follows `status()` of the client: `disconnect` and `reconnect` (broker-t605).
    - **Kafka**: librdkafka tells a lost broker only as an error line, which is also written for one
      broker of many and for an idle connection. So the line only makes the driver ask the cluster
      (`listTopics`); the broker is down when it does not answer, and asked again with
      `retryDelayOf` until it does (broker-t606; seen with Redpanda stopped and started).
    - **`isConnected` stays true**: a required broker goes on handing its calls to the client, which
      rides out a short outage.
