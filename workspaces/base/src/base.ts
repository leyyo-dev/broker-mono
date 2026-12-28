import {
  type AnyClass,
  asl,
  callHandler,
  BaseError,
  callDeadline,
  callSignal,
  closing,
  config,
  type ConnectionDirection,
  connections,
  contractNames,
  correlation,
  DeveloperError,
  getFqn,
  HandlerTimeoutError,
  headerAliases,
  type HookSet,
  logger,
  messaging,
  messagingCommandTool,
  type MessagingEndpointInput,
  messagingHookTool,
  type MessagingPolicy,
  messagingPolicyTool,
  type MessagingReaderCommand,
  type MessagingTarget,
  propagation,
  sourceHookTool,
  sourceSettings,
  type SourceSettings,
  systemInfo,
  timeLimits,
  tracing,
  ServiceUnavailableError,
  ValidationError,
} from '@leyyo/core';
import { retryTool } from '@leyyo/util-retry';
import { AsyncLocalStorage } from 'node:async_hooks';
import { createHash, randomUUID } from 'node:crypto';
import type { BrokerAuthenticationError } from './errors/broker-authentication.error.ts';
import type { BrokerMessageTooLargeError } from './errors/broker-message-too-large.error.ts';
import type { BrokerQuotaError } from './errors/broker-quota.error.ts';
import {
  deadLetterPicker,
  type DeadLetter,
  type DeadLetterListOptions,
  type DeadLetterPage,
  type DeadLetterPlace,
  type DeadLetterSelection,
  type DeadLetterSupport,
  type WireDeadLetter,
  type WireDeadLetters,
} from './dead-letters.ts';
import { BrokerDeadLetterNotFoundError } from './errors/broker-dead-letter-not-found.error.ts';
import { BrokerReplayEndedError } from './errors/broker-replay-ended.error.ts';
import { BrokerDataVersionInvalidError } from './errors/broker-data-version-invalid.error.ts';
import { BrokerDeliveryLimitError } from './errors/broker-delivery-limit.error.ts';
import { BrokerEventHeldError } from './errors/broker-event-held.error.ts';
import { BrokerTimeoutError } from './errors/broker-timeout.error.ts';
import { BrokerUnavailableError } from './errors/broker-unavailable.error.ts';
import { BrokerValueBinaryError } from './errors/broker-value-binary.error.ts';
import { BrokerConfig } from './config/broker.config.ts';
import type { BrokerConnectionScope } from './broker-connection-scope.ts';
import { brokerHooks, type BrokerHook } from './hooks.ts';
import type { ConsumeResult } from './consume-result.ts';
import type { ConsumerStatus } from './consumer-status.ts';
import { DeliveryModeItems, type DeliveryMode } from './delivery-mode.ts';
import type { CloudEventsMode } from './cloud-events-mode.ts';
import { brokerMetrics } from './metrics.ts';
import {
  createCacheEventLedger,
  createMemoryEventLedger,
  type BrokerEventLedger,
} from './event-ledger.ts';
import { brokerEventScope } from './broker-event.ts';
import { brokerEventLedgers } from './event-ledgers.ts';
import { checkedInputs } from './checked-inputs.ts';
import { brokerPayloadChecks, type BrokerPayloadBinary } from './payload-check.ts';
import { brokerRelay } from './relay.ts';
import { RetryModeItems, type RetryMode } from './retry-mode.ts';
import { TopicCacheImpl, type BrokerTopicCache } from './topic-cache.ts';
import { FQN } from './leyyo/namespace.ts';

/** The error classes a driver maps an error of its library to (`BrokerBase.errorClassOf`). */
export type BrokerErrorClass =
  | typeof BrokerUnavailableError
  | typeof BrokerQuotaError
  | typeof BrokerTimeoutError
  | typeof BrokerMessageTooLargeError
  | typeof BrokerAuthenticationError;

/**
 * The options every broker driver's options extend: how consumers retry, how long a call may take
 * and how many topics the broker keeps clients and markers for.
 */
export interface BrokerOptions {
  /** How many times a failed message is tried again before it goes to the dead letters; 3 by default. */
  readonly retries?: number | undefined;
  /**
   * The wait before the first new try, in milliseconds; 1000 by default. It doubles with every try
   * (1 s, 2 s, 4 s...) up to `retryMaxDelayMs`.
   */
  readonly retryDelayMs?: number | undefined;
  /** The longest wait between two tries, in milliseconds; 30000 by default. */
  readonly retryMaxDelayMs?: number | undefined;
  /**
   * How long one try of a handler may take, in milliseconds; 60000 by default. When it passes, the
   * try's `message.signal` is aborted with `HandlerTimeoutError` of `@leyyo/core`, and the base
   * waits up to `handlerGraceMs` for the handler to end. A handler that ends in that time has
   * failed with the timeout and is tried again like any failure. One that does not is logged as an
   * error and the message is not tried again in the process: it fails back to the driver, so the
   * broker's own redelivery decides (two tries never overlap in one process). JavaScript cannot
   * cancel a promise: a handler must honour its signal (pass it to its calls, check it between
   * steps), and stay idempotent, since a redelivered message may run while it still runs.
   */
  readonly handlerTimeoutMs?: number | undefined;
  /**
   * How long the base waits, after a try timed out and its signal was aborted, for the handler to
   * end, in milliseconds (0 to 600000); 5 % of the handler's timeout by default, at least 1000
   * (the same rule in every messaging area of Leyyo).
   */
  readonly handlerGraceMs?: number | undefined;
  /**
   * The longest one call of the broker may take, in milliseconds (0 to 3600000): connecting, a
   * publish with the creation of its topic, starting a consumer, a dead letter's publish, a replay's
   * move, a health check (`dsr.10.3`). 120000 by default: a ceiling that only ends a call that
   * would wait forever, never a slow one; `0` turns it off. A call past it fails with
   * `BrokerTimeoutError` (504), which never marks the connection down; what it still makes later
   * (a consumer that started) is stopped. The library's own timeouts (`.native(...)`) still apply
   * within it.
   */
  readonly callTimeoutMs?: number | undefined;
  /**
   * The most topics the broker keeps something for (1 to 1000000): the topics it created, the
   * markers of the topics it wrote to, and per driver the clients of a topic (a publisher of Pub/Sub,
   * a sender of Service Bus, an ARN of SNS). 1000 by default; past it the least recently used is
   * dropped (its client closed) with a warning, and made again on its next use (`prd.6.1`).
   */
  readonly maxTopics?: number | undefined;
  /**
   * The name of the cache connection of `@leyyo/cache` (an optional peer) that keeps the events
   * the listeners finished (outbox-65), shared by every pod; `BROKER_EVENT_LEDGER` when missing,
   * else the memory of the process, which drops a second copy only when the same pod takes it. A
   * ledger attached to the broker's name (`brokerEventLedgers.attach`) wins over all of them.
   */
  readonly eventLedger?: string | undefined;
  /**
   * How long a listener remembers the event of a message it settled, in milliseconds (0 to
   * 2592000000, 30 days); 86400000 (24 hours) by default, `0` turns it off. A message whose
   * `event-id` header (written by the outbox's relay) names an event a listener of its topic and
   * group settled within it, or one that holds it now, is dropped: acknowledged without running
   * its handler. A message without the header is never dropped.
   */
  readonly eventWindowMs?: number | undefined;
  /**
   * How the broker writes its messages as CloudEvents 1.0: `off` (the default), `binary` (the
   * attributes as headers of the driver's binding: `ce_` on Kafka, `cloudEvents:` on AMQP,
   * `ce-` elsewhere) or `structured` (one JSON body, `application/cloudevents+json`).
   * `BROKER_CLOUD_EVENTS` wins over it. A listener reads all of them, and messages of other
   * producers that follow the bindings.
   */
  readonly cloudEvents?: CloudEventsMode | undefined;
  /**
   * Whether a listener takes the context fields of a message's W3C `baggage` header (the fields
   * marked `propagate`, `propagation` of `@leyyo/core`). The broker's own setting wins; without one
   * `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by default), so whoever can publish
   * cannot set them. Turn it on only for a broker inside the platform, where every publisher is a
   * service of it. The broker writes the header when it publishes either way.
   */
  readonly isBaggageTrusted?: boolean | undefined;
  /**
   * Whether the broker opens at start also without listeners. Off by default (on for the memory
   * driver): a broker with a listener opens at start, one without opens on its first publish (or
   * other call), so its library is loaded and its connection made only then, and a wrong secret
   * shows there. Its config is still read and checked at start. `BROKER_EAGER` wins over it.
   */
  readonly eager?: boolean | undefined;
  /**
   * Whether its listeners subscribe at start; on by default. Off, they are held back (logged once,
   * waiting in the health check) until `listeners.start(...)`: one image runs web pods without
   * consumers and worker pods with them. `BROKER_LISTENERS` wins over it.
   */
  readonly listeners?: boolean | undefined;
  /**
   * How long the client of the connection lives: `process` (default), one client for the process;
   * `request`, one client per request, only on a driver that runs per request
   * (`connectionScopes`), else a developer error (`leyyo.broker.unsupported-scope`). Given in code
   * only: no driver config reads it, as it follows the runtime, not the deployment.
   */
  readonly connectionScope?: BrokerConnectionScope | undefined;
}

/** The name of a broker created without one. */
export const BROKER_DEFAULT_NAME = 'main';

/**
 * Where a broker takes its settings from, given by its setup: the options themselves, or the config
 * section to read them from at bootstrap (`SourceSettings` of `@leyyo/core`).
 */
export type BrokerSettings<O extends object, C extends object> = SourceSettings<O, C>;

/**
 * What only the packages of leyyo use of a broker (`nam.1.6`), e.g. a package that shares an
 * attached connection.
 * @internal
 */
export interface BrokerBaseLeyyo<O> {
  /** The options of the broker, read from its config on the first call (after the load). */
  options(): O;
  /** What `.native(...)` gave the driver; `undefined` without it. */
  readonly library: unknown;
  /**
   * Whether the broker opens at start also without listeners: `BROKER_EAGER`, else its own
   * `eager`. Reads its options (after the config load).
   * @throws {DeveloperError} `leyyo.broker.eager-request` for `BROKER_EAGER=true` on a connection
   * of the request scope.
   */
  isEager(): boolean;
  /**
   * Whether its listeners subscribe at start: `BROKER_LISTENERS`, else its own `listeners`. Reads
   * its options (after the config load).
   */
  isListening(): boolean;
  /**
   * Gives the broker the hooks of its own (`.hook(...)` of its setup); its setup calls it before
   * it opens.
   */
  setHooks(own: HookSet<BrokerHook>): void;
  /**
   * `publish` for Leyyo's own topics: it takes `leyyo.` topics (the hook transport,
   * leyyo/common-mono's `docs/hooks.md`), which the public `publish` refuses.
   */
  publish<D>(topic: string, input: PublishInput<D>): Promise<void>;
  /**
   * `subscribe` for Leyyo's own topics: it takes `leyyo.` topics, `service` replaces the
   * service name in the group (`<service>.<purpose>`) and `instance` the pod's `HOSTNAME` in a
   * broadcast group (`<service>.<purpose>.<instance>`).
   * @throws {DeveloperError} `leyyo.broker.invalid-group` for a service, and
   * `leyyo.broker.invalid-instance` for an instance, that is not kebab-case.
   */
  subscribe<D>(
    options: SubscribeOptions<D>,
    service?: string,
    instance?: string,
  ): Promise<Subscription>;
  /** Pauses the readers the command of the hub names (`docs/hooks.md` 7.4 of leyyo/common-mono). */
  pauseReaders(command: MessagingReaderCommand): Promise<void>;
  /** Resumes the readers the command names that no other pause holds. */
  resumeReaders(command: MessagingReaderCommand): Promise<void>;
  /**
   * Whether the broker was closed (`close`) and has not opened again since: what is sent to it now
   * would reopen it or fail.
   */
  isClosed(): boolean;
  /**
   * Refuses the binary values of a topic the broker cannot carry; `BrokerHost` hands it to the
   * payload check at start.
   * @throws {DeveloperError} `leyyo.broker.unsupported-bytes`, `leyyo.broker.structured-bytes`.
   */
  checkBytes(topic: string): void;
  /**
   * The endpoints the broker has now, as they were given to the hooks: those of its living
   * readers and the writers it declared (`declare`); none once it is closed. The pool gives them
   * to `messagingHookTool.registerSource`, for a hook attached after they were declared.
   */
  endpoints(): MessagingEndpointInput[];
  /**
   * Calls `listener` every time the broker opens, after its `opened` hooks were told; returns what
   * removes it. A listener that throws is logged and never fails the open.
   */
  onOpened(listener: () => void): () => void;
}

/** The messages a subscription's handlers work on now: the calls they make run inside one. */
interface Turns {
  readonly active: Set<Turn>;
  /** The consumer group, with the instance of a broadcast. */
  readonly group: string;
  /** The group without the instance of a broadcast: the label of its metrics. */
  readonly metricGroup: string;
  readonly topics: readonly string[];
}

/** One message of a subscription being handled. */
interface Turn {
  readonly owner: Turns;
  /**
   * Aborted when its consumer stops or the broker closes: the running try's signal is aborted
   * with it, and the message is not tried again here (it comes again).
   */
  readonly stopping: AbortController;
}

/** A running consumer: what aborts the waits between its tries, and its handlers' turns. */
interface ConsumerEntry {
  readonly controller: AbortController;
  readonly turns: Turns;
}

/** A consumer the hub may pause: its endpoints and how it starts again. */
interface BrokerReader {
  readonly endpoints: readonly MessagingEndpointInput[];
  /** The messages its handler works on now. */
  readonly turns: Turns;
  /** Starts the consumer; `signal` ends the waits between the tries once it is stopped. */
  readonly start: (signal: AbortSignal) => Promise<WireConsumer>;
  consumer: WireConsumer | undefined;
  isPaused: boolean;
  /** The start, pauses and resumes of the reader, run one after another. */
  queue: Promise<void>;
  /** Ends the tries in the background after a resume that failed (`_retryResume`). */
  resuming?: AbortController | undefined;
  /** Whether its first start is under way. */
  isStarting: boolean;
}

/** The options of consumers that are numbers, with the smallest and the largest value each takes. */
const LIMITED_OPTIONS = {
  retries: [0, 100],
  retryDelayMs: [0, 300_000],
  retryMaxDelayMs: [0, 300_000],
  handlerTimeoutMs: [1, 3_600_000],
  handlerGraceMs: [0, 600_000],
  callTimeoutMs: [0, 3_600_000],
  maxTopics: [1, 1_000_000],
  eventWindowMs: [0, 2_592_000_000],
} as const;

/** The header the outbox's relay writes its id into (`OUTBOX_EVENT_ID_HEADER` of `@leyyo/outbox`). */
const EVENT_ID_HEADER = 'event-id';
/** The consumer group a replayed dead letter failed in; the ledger lets that group run it again. */
const REPLAY_GROUP_HEADER = 'replay-group';
/** The id of a replayed dead letter: its event for the ledger of `REPLAY_GROUP_HEADER`. */
const REPLAY_ID_HEADER = 'replay-id';
/** Set on a dead letter replayed by its id: every other group than `REPLAY_GROUP_HEADER` skips it. */
const REPLAY_ONLY_HEADER = 'replay-only';
/** The content type of a CloudEvent in structured mode. */
const STRUCTURED_TYPE = 'application/cloudevents+json';
/** How long a settled event is remembered without `eventWindowMs`: 24 hours. */
const DEFAULT_EVENT_WINDOW_MS = 86_400_000;

/** The wait before a held event is asked again: doubled every time, up to the most. */
const HELD_POLL_MS = 100;
const HELD_POLL_MAX_MS = 2_000;

/** Past the longest hold: a ledger may round its times up to whole seconds. */
const HELD_MARGIN_MS = 2_000;

/** A message to publish. */
export interface PublishInput<D = unknown> {
  /** Messages with the same key keep their order. */
  readonly key?: string;
  /** The payload; sent as JSON. */
  readonly data: D;
  /**
   * The version of the payload's shape; 1 by default. A breaking change raises it on the same
   * topic; only one that consumers cannot read side by side moves to a topic ending in `v2`, `v3`,
   * ... (`nam.9.2`).
   */
  readonly dataVersion?: number;
  /** Own headers; the names of `RESERVED_HEADERS` are written by the broker. */
  readonly headers?: Readonly<Record<string, string>>;
  /**
   * The time after which the message is not run anymore: a `Date` or epoch milliseconds, written
   * to its `Deadline` header as ISO 8601 in UTC (`callDeadline.toMessage` of `@leyyo/core`). A
   * consumer gets it as the deadline of the message's call (`callDeadline.remainingMs`,
   * `callDeadline.signal`); a message that comes, or whose next try would begin, past it is not
   * run, not tried again and not sent to the dead letters: it is acknowledged, logged once as a
   * warning and counted with the result `expired`. It is given for this message
   * and never taken from the deadline of the call that publishes: an event published by a request
   * is meant to outlive it. Without it a message has no deadline.
   */
  readonly deadline?: Date | number;
  /**
   * The `type` of the message as a CloudEvent, when the broker writes CloudEvents (`cloudEvents`):
   * the FQN of the event (`company.orders.OrderCreated`); the topic when missing.
   */
  readonly type?: string;
}

/** A received message. */
export interface BrokerMessage<D = unknown> {
  readonly topic: string;
  readonly key: string | undefined;
  readonly data: D;
  readonly dataVersion: number;
  readonly headers: Readonly<Record<string, string>>;
  /**
   * Aborted, with `HandlerTimeoutError`, when the try runs longer than its `handlerTimeoutMs`; with
   * `BrokerUnavailableError` (`op: 'stop'`) when its consumer stops or the broker closes (a pause,
   * `stop()`, `close()` at shutdown), so a drain does not wait for the whole timeout. Each try gets
   * a signal of its own. Pass it to the calls the handler makes (`fetch`, drivers) or check it
   * between steps, and stop when it is aborted; a handler that ignores it keeps running, and the
   * stop waits for it up to its timeout. A try stopped this way is not tried again in the process
   * and never goes to the dead letters: the message comes again. The handler of a consumer that
   * stops its own subscription or closes its own broker keeps its signal.
   *
   * The calls the handler makes without a signal follow another one (`callSignal`, `ctx.signal` of
   * a listener): aborted at the timeout and when the lease is lost, never by a stop.
   */
  readonly signal: AbortSignal;
}

/** A consumer: the topics, what it is for, and what it does with each message. */
export interface SubscribeOptions<D = unknown> {
  /** Serve outcome used by drivers that support deferred pull admission. */
  readonly activationOutcome?: Promise<boolean>;
  /**
   * The topics, by name or by their policy (`MessagingPolicy` of `@leyyo/core`); a service outside
   * a policy's readers is refused.
   */
  readonly topics: MessagingTarget | readonly MessagingTarget[];
  /** The purpose of the consumer; the group is `<service>.<purpose>`. */
  readonly purpose: string;
  /** Why the consumer is there, in a few words; it goes to the central application with it. */
  readonly reason?: string;
  /** Runs for each message in a context of its own, with the message's correlation id. */
  readonly handler: (message: BrokerMessage<D>) => Promise<void>;
  /** Every instance receives every message (e.g. clearing a local cache): one group per instance. */
  readonly isBroadcast?: boolean;
  /** A new group starts at the oldest message instead of the newest. */
  readonly fromBeginning?: boolean;
  /** Tries before the dead letters; the broker's `retries` by default. */
  readonly retries?: number;
  /** The wait before the first new try, doubled every time; the broker's `retryDelayMs` by default. */
  readonly retryDelayMs?: number;
  /** The longest wait between two tries; the broker's `retryMaxDelayMs` by default. */
  readonly retryMaxDelayMs?: number;
  /** How long one try of the handler may take; the broker's `handlerTimeoutMs` by default. */
  readonly handlerTimeoutMs?: number;
  /**
   * How long a timed-out try may take to end after its signal was aborted; the broker's
   * `handlerGraceMs` by default.
   */
  readonly handlerGraceMs?: number;
  /**
   * `subscribe` answers once the driver assigned the consumer its share (Kafka's partitions), at
   * most `ASSIGN_WAIT_MS` (30 s); a driver without assignments reads at once anyway. For a
   * consumer that must not miss what is published right after it starts, such as the answers of
   * a request: a new Kafka group reads only what comes after it joined.
   */
  readonly waitsForAssignment?: boolean;
  /**
   * How its messages reach it: `pull` (the default) starts a consumer of the driver, which takes
   * them from the broker; `push` starts none and opens nothing, and the messages come through
   * `Subscription.deliver(...)` from the platform that holds them, which settles each by the
   * outcome it gets back. A pushed consumer is never a broadcast (`isBroadcast`): the platform
   * hands a message to one place. The hub pauses and resumes it as any reader.
   */
  readonly mode?: DeliveryMode;
}

/** A running consumer. */
export interface Subscription {
  /** The consumer group. */
  readonly group: string;
  /** The topics it reads. */
  readonly topics: readonly string[];
  /**
   * Stops the consumer. Called from its own handler it does not wait for the consumer to stop
   * (that waits for the handler): the stop ends after the handler, a failure of it is logged.
   */
  stop(): Promise<void>;
  /**
   * Handles the messages a platform pushed (a consumer of `mode: 'push'`), in their order, one
   * after another, each as a pulled message is handled (its context, its timeout, its dead
   * letter), and answers the outcome of each in that order, for the platform to settle the
   * message: acknowledged (`isAcked`: handled, or moved to `<topic>.dlq`), or given back to be
   * delivered again. With `retryMode: 'single-try'` (the default) a failed try is given back at
   * once with the wait before the next try (`retryDelayMs`), and the platform's count of
   * deliveries (`WireMessage.deliveryCount`) sends it to the dead letters once `retries + 1`
   * tries are spent; with `in-process` the tries run here, waiting between them. A consumer
   * stopped, paused or closed gives every message back (`BrokerUnavailableError`, `op: 'stop'`),
   * so the platform delivers it again later. Never rejects for a message.
   * @throws {DeveloperError} `leyyo.broker.not-push` on a consumer of `mode: 'pull'`,
   * `leyyo.broker.unknown-topic` for a topic it does not read, `leyyo.broker.invalid-options` for
   * messages that are not `WireMessage`s or another retry mode.
   */
  deliver(
    topic: MessagingTarget,
    messages: readonly WireMessage[],
    options?: DeliverOptions,
  ): Promise<DeliveryOutcome[]>;
}

/** Options of `Subscription.deliver` and `listeners.deliver`. */
export interface DeliverOptions {
  /**
   * Who tries a failed message again: the platform (`single-try`, the default), or the process,
   * waiting between the tries (`in-process`), for a platform that delivers a message once.
   */
  readonly retryMode?: RetryMode;
}

/**
 * How a pushed message ended (`Subscription.deliver`, `listeners.deliver`). A stable public
 * contract: a host of a platform maps it to the platform's own answer (an ack, a retry with a
 * delay), so a change to it is a breaking change.
 */
export interface DeliveryOutcome {
  /**
   * Whether the platform acknowledges the message: it was handled, or it was moved to
   * `<topic>.dlq`. Otherwise it is given back, to be delivered again.
   */
  readonly isAcked: boolean;
  /**
   * How the base settled it (as the `result` of `broker_messages_consumed_total`): `ok`,
   * `retried`, `dead-letter`, `expired` (past its deadline, acknowledged without a try), or `kept`
   * (a dead letter whose handler failed, given back). Missing
   * for a message given back without being settled: a failed try of `single-try`, a stop, a
   * pause, a lost lease, an overrun.
   */
  readonly result?: ConsumeResult;
  /** Why it is given back; missing for an acknowledged message. */
  readonly error?: unknown;
  /**
   * The wait before the next try, for a try of `single-try` that failed with tries left: the wait
   * `in-process` would have made (`retryDelayMs` doubled per try, at most `retryMaxDelayMs`),
   * for the host to pass on to the platform's retry.
   */
  readonly retryDelayMs?: number;
}

/**
 * A message as the driver sends and receives it, or as a platform pushes it
 * (`listeners.deliver(...)`). A stable public contract: a host of a platform (an edge queue
 * consumer, a push subscription) builds it from the platform's message, so a change to it is a
 * breaking change.
 */
export interface WireMessage {
  readonly key?: string;
  /**
   * The body: a text (JSON), or bytes for a value in a binary format (Avro, Protobuf), which only a
   * driver with `canCarryBytes` sends. A driver tells the two apart with `wireValueTool.read`.
   */
  readonly value: string | Uint8Array;
  readonly headers: Readonly<Record<string, string>>;
  /** The id the system gives a received message, if any; `messaging.messageId`. */
  readonly messageId?: string;
  /**
   * Writes the call fields only the driver has (a Kafka partition and offset) into the context of
   * a received message; the base runs it in that context, after `messaging`.
   */
  readonly writeCallFields?: () => void;
  /**
   * Aborted by the driver when it lost the message's lease: its visibility, lock or ack deadline
   * could not be kept, so the server gives it to another consumer. The base then aborts the
   * handler's signal with the reason (fencing), stops waiting for it like at its timeout, and
   * fails the message back without another try or a dead letter. Left out by a driver that
   * cannot tell (its library keeps the lease itself).
   */
  readonly leaseLost?: AbortSignal;
  /**
   * How many times the broker delivered the message, this delivery included (1 the first time),
   * when the driver can tell: the server's own count (NATS `deliveryCount`, SQS
   * `ApproximateReceiveCount`, the `x-delivery-count` of a quorum queue, Service Bus
   * `deliveryCount`, Pub/Sub `deliveryAttempt` with a dead-letter policy) or the driver's own
   * (Kafka, per partition). Each earlier delivery counts as one try spent (`_consume`): a message
   * the broker keeps giving back still reaches the dead letters after `retries + 1` tries. Left out
   * when nothing counts them.
   */
  readonly deliveryCount?: number;
}

/** What the driver needs to run a consumer. */
export interface WireConsumerOptions {
  /** Prepare during subscribe and defer the first pull when the driver supports it. */
  readonly activationOutcome?: Promise<boolean>;
  readonly group: string;
  readonly topics: readonly string[];
  readonly fromBeginning: boolean;
  /** One group per instance (`isBroadcast`); a driver may drop its queue when the instance goes. */
  readonly isBroadcast: boolean;
  /**
   * Handles one message; a rejection means it was not handled and must come again. The base has
   * logged why before it rejects (`log.5.3`), so a driver logs the rejection without the error.
   */
  readonly onMessage: (topic: string, message: WireMessage) => Promise<void>;
  /**
   * Tells what the driver assigned to this instance for a topic, when it changed: the Kafka
   * partitions (`{ partitions: [0, 3] }`). A driver without assignments never calls it.
   */
  readonly onAssigned?: (topic: string, details: Readonly<Record<string, unknown>>) => void;
  /**
   * Reads the dead letters the broker keeps for a `.dlq` topic (the queue, subscription or stream
   * `createTopics` made for it), not a queue of the group: `replay` sets it. A driver whose
   * groups read a log from its start (Kafka, NATS) reads with the group as usual.
   */
  readonly isKept?: boolean;
  /**
   * The longest the base may take with one message before it answers `onMessage`: every try at
   * its timeout and every wait between them (`maxHandlingMsOf`). A driver whose server takes a
   * message back after a while (Kafka's poll interval) keeps it longer; missing for a replay.
   */
  readonly maxHandlingMs?: number;
  /**
   * Aborted when the call that starts the consumer ran out of `callTimeoutMs`: a driver whose
   * consumer waits for the server to be ready gives up, closes it and fails, so a consumer that
   * comes up later never keeps trying in the background. Missing outside such a call.
   */
  readonly signal?: AbortSignal;
}

/** Options of `replay`. */
export interface ReplayOptions {
  /** At most this many dead letters are moved; every one by default. */
  readonly limit?: number;
  /** The replay ends when no dead letter came for this long; 5 seconds by default. */
  readonly idleMs?: number;
  /**
   * Only this dead letter: its own id (`DeadLetter.id`), or the id of its event when one letter
   * fits it. Needs a driver that can select (`deadLetterSupport`); without `limit` and `idleMs`.
   */
  readonly id?: string;
  /** With `id`: the consumer group the letter failed in, when its event failed in several. */
  readonly group?: string;
}

/** What a replay did. */
export interface ReplayResult {
  /** The topic the dead letters went back to. */
  readonly topic: string;
  /** How many were moved. */
  readonly moved: number;
  /**
   * How many were past their deadline (`Deadline`): not moved, since nobody waits for them
   * anymore, and gone from the dead letters.
   */
  readonly expired: number;
}

/** A consumer of the driver. */
export interface WireConsumer {
  stop(): Promise<void>;
  /**
   * Whether the consumer still takes messages: `false` once it ended by itself (its loop failed
   * and does not start again). Read at every health check, so it reads state only. Left out by a
   * driver whose consumers start again on their own.
   */
  isRunning?(): boolean;
  /**
   * The messages of its topics waiting for its group, read in one cheap question of the server
   * (Kafka: the end offsets less the committed ones), at every health check. Left out by a driver
   * that cannot tell it cheaply.
   */
  lag?(signal: AbortSignal): Promise<number>;
}

/** How a consumer of the pod is doing: an entry of `BrokerBase.consumers()`. */
export interface BrokerConsumerState {
  /** The consumer group, with the instance of a broadcast. */
  readonly group: string;
  readonly topics: readonly string[];
  readonly status: ConsumerStatus;
  /** The messages its handlers work on now. */
  readonly handling: number;
  /**
   * The messages of its topics waiting for its group, for a running consumer of a driver that
   * reads it cheaply; missing when it could not be read.
   */
  readonly lag?: number;
}

/**
 * The header that carries the message key on drivers without a key of their own (RabbitMQ, NATS,
 * SNS/SQS, Service Bus, Pub/Sub attributes).
 */
export const BROKER_KEY_HEADER = 'message-key';

/** The end of a dead letter topic's name: `<topic>.dlq` (`nam.9.4`). */
export const BROKER_DLQ_SUFFIX = '.dlq';

/** The waits of `retryDelayOf`: 1 s doubled up to 30 s, spread by ±20 %. */
const RECONNECT_RETRY = { times: 0, delayMs: 1000, maxDelayMs: 30_000, jitter: 0.2 } as const;

/** The longest a call of the broker takes without `callTimeoutMs`. */
const CALL_TIMEOUT_MS = 120_000;

/** The most declared topics a broker keeps for a late hook, as the endpoint memory of core. */
const MAX_DECLARED = 10_000;
/** The most topics a broker keeps something for without `maxTopics`. */
const MAX_TOPICS = 1000;

/** The scopes of a driver that opens one client for the process. */
const PROCESS_SCOPE: readonly BrokerConnectionScope[] = Object.freeze(['process']);

/** Headers the broker writes itself. */
export const RESERVED_HEADERS: readonly string[] = Object.freeze([
  correlation.eventHeader,
  'data-version',
  'content-type',
  // Drivers without a message key of their own (RabbitMQ) carry it in this header.
  BROKER_KEY_HEADER,
  'dlq-error',
  'dlq-attempts',
  'dlq-topic',
  'dlq-group',
  'dlq-id',
  REPLAY_GROUP_HEADER,
  REPLAY_ID_HEADER,
  REPLAY_ONLY_HEADER,
  // Written from `deadline` of the publish (`callDeadline.messageHeader`, `Deadline`).
  callDeadline.messageHeader.toLowerCase(),
]);

/**
 * A dead letter whose handler failed, or a message whose payload check could not ask: given back
 * to the driver with the error.
 */
interface KeptDeadLetter {
  readonly kind: 'kept';
  readonly error: unknown;
}

/** A failed try of `single-try` with tries left: given back, the platform tries it again. */
interface RetryLater {
  readonly kind: 'retry';
  readonly error: unknown;
  readonly retryDelayMs: number;
}

/** How a message is handled: pushed or pulled, and who tries it again. */
interface ConsumeMode {
  /** Pushed by a platform: the broker may not be open, so a dead letter opens it. */
  readonly isPushed: boolean;
  /** One try per delivery: a failed one is given back (`RetryLater`), never waited for here. */
  readonly isSingleTry: boolean;
}

/** The messages of a pushed consumer go to `deliver`; it starts no consumer of the driver. */
interface BrokerPush extends WireConsumer {
  deliver(
    topic: string,
    messages: readonly WireMessage[],
    isSingleTry: boolean,
  ): Promise<DeliveryOutcome[]>;
}

/** The mode of a pulled message: tried in the process, on an open broker. */
const PULLED: ConsumeMode = { isPushed: false, isSingleTry: false };

/** How a consumer tries a failed message again. */
interface RetryPolicy {
  readonly retries: number;
  readonly delayMs: number;
  readonly maxDelayMs: number;
  readonly timeoutMs: number;
  /** How long a timed-out try may take to end after its signal was aborted (`handlerGraceMs`). */
  readonly graceMs: number;
}

const NAME = /^[a-z][a-z0-9]*(-[a-z0-9]+)*$/;
const SEGMENT = '[a-z0-9]+(-[a-z0-9]+)*';
const TOPIC = new RegExp(`^${SEGMENT}(\\.${SEGMENT})+$`);
const DLQ = BROKER_DLQ_SUFFIX;
/** A segment of a topic name that is a version (`v1`, `v2`, `v02`). */
const VERSION_SEGMENT = /^v[0-9]+$/;
/**
 * The version a topic may end with (`nam.9.2`): `v2`, `v3`, ... for a breaking change that
 * consumers cannot read side by side on the old topic; the first version has none.
 */
const TOPIC_VERSION = /^v([2-9]|[1-9][0-9]+)$/;
/** How long a replay waits for the next dead letter before it ends. */
const REPLAY_IDLE_MS = 5000;
/** The longest wait of `subscribe` for the assignment (`SubscribeOptions.waitsForAssignment`). */
const ASSIGN_WAIT_MS = 30_000;
/** How long a replay waits for its partitions (`canAssignPartitions`) before it ends with none. */
const REPLAY_ASSIGN_MS = 60_000;
/** Topics of Leyyo itself (the hook transport); an application never names one. */
const LEYYO_TOPIC = 'leyyo.';

const log = logger.named(FQN.of('BrokerBase'));

/** What `bounded` races a call with. */
const LATE = Symbol('late');

/**
 * A named connection to a message broker. Drivers extend it and implement the protected methods;
 * the base checks topics and groups, writes the headers, runs every message in a context of its
 * own, retries failed messages and moves them to `<topic>.dlq` at the end.
 */
export abstract class BrokerBase<
  N = unknown,
  O extends BrokerOptions = BrokerOptions,
  C extends object = O,
> {
  /**
   * The setup of the connection `main`, configured: `{Driver}.configure({ ... })`. The steps after
   * it (`.native(...)`, `.hook(...)`) chain; `.attach()` is optional: it builds the connection there
   * and returns it, else the connection is built when the application starts.
   */
  static configure<S extends { configure(value: never): S }>(
    this: { create(name?: string): S },
    value: Parameters<S['configure']>[0],
  ): S {
    return this.create().configure(value);
  }

  /** The setup of a connection with a name, configured next: `{Driver}.named('reports').configure({ ... })`. */
  static named<S extends { configure(value: never): S }>(
    this: { create(name?: string): S },
    name: string,
  ): Pick<S, 'configure'> {
    const setup = this.create(name);
    return { configure: (value) => setup.configure(value) };
  }

  /**
   * What the driver does with its server: `mixed` for a broker (it publishes and consumes). A
   * driver that only publishes says `outbound`; a listener mounted on it is a developer error at
   * start. Read by `BrokerHost` to decide when the connection opens (`connections.start` of
   * `@leyyo/core`).
   */
  static direction: ConnectionDirection = 'mixed';

  /**
   * Whether a connection of the driver opens at start when neither its own `eager` (option or
   * key) nor the area's `_EAGER` key says: off, so it opens on its first use. A memory driver
   * says `true`: it loads no library and opens nothing real, so its `native` reads right after
   * the start; `eager: false` still makes it open on its first use.
   */
  static defaultEager = false;

  /** The name of the broker, unique among the brokers of the process. */
  readonly name: string;
  /** The driver, e.g. `kafka`. */
  readonly tech: string;
  private readonly _sourceSettings: BrokerSettings<O, C>;
  private readonly _libraryGiven: unknown;
  private _resolved: O | undefined;
  private _leyyo: BrokerBaseLeyyo<O> | undefined;
  /** The topics known to exist, so they are created once (`_ensure`). */
  private readonly _brokerTopics: BrokerTopicCache<true>;
  /** The running consumers, with what aborts the waits between the tries of their messages. */
  private readonly _brokerConsumers = new Map<WireConsumer, ConsumerEntry>();
  /** The message whose handler makes a call: a consumer stopped from its own handler never waits for itself. */
  private readonly _brokerTurns = new AsyncLocalStorage<Turn>();
  /** Grows with every close: a consumer that started across a close stops at once. */
  private _brokerEpoch = 0;
  private readonly _brokerReaders = new Set<BrokerReader>();
  private _brokerOpenedAt: number | undefined;
  /** Set by `close`, cleared by the next open (`$leyyo.isClosed`). */
  private _brokerIsClosed = false;
  /** The connection the tries run on; `isLeft` once a close let go of it (`_timed`). */
  private _brokerLink = { isLeft: false };
  /** Called after every open (`$leyyo.onOpened`). */
  private readonly _brokerOpenListeners = new Set<() => void>();
  /** The markers of the topics the broker wrote to (`_writerOf`). */
  private readonly _brokerWriters: BrokerTopicCache<() => void>;
  /**
   * The topics `declare` named, with their policies, for a hook attached later; apart from the
   * markers, so writing to many other topics never drops one. At most `MAX_DECLARED`.
   */
  private readonly _brokerDeclared = new Map<string, MessagingPolicy | undefined>();
  private _brokerOwnHooks: HookSet<BrokerHook> | undefined;
  /**
   * The topics with a misplaced version segment warned about once (`_checkTopic`); at most
   * `MAX_TOPICS`, the later ones are not warned about.
   */
  private readonly _brokerVersioned = new Set<string>();
  /** The open under way, shared by the callers of `connect` meanwhile. */
  private _brokerOpening: Promise<void> | undefined;
  private _brokerOpenAbort: AbortController | undefined;
  /** When a payload check could not ask last (`isSetupFailure`), in `performance.now()`. */
  private _setupFailedAt: number | undefined;
  /** The ledger of the events of the listeners, made on its first use (`_eventLedger`). */
  private _brokerLedger: Promise<BrokerEventLedger> | undefined;
  /** The pushed consumers (`mode: 'push'`) among the consumers of the readers. */
  private readonly _brokerPushes = new WeakMap<WireConsumer, BrokerPush>();

  /**
   * Takes the driver, the name, where the settings come from and what `.native(...)` gave. Options
   * given in code are checked here; a config when it is read.
   * @throws {DeveloperError} `leyyo.broker.invalid-name`, `leyyo.broker.invalid-options`,
   * `leyyo.broker.unsupported-scope`.
   */
  protected constructor(
    tech: string,
    name: string | undefined,
    settings: BrokerSettings<O, C>,
    library?: unknown,
  ) {
    const given = name ?? BROKER_DEFAULT_NAME;
    if (!NAME.test(given)) {
      throw new DeveloperError('leyyo.broker.invalid-name', 'A broker name is kebab-case', {
        name: given,
        hint: 'A broker name is a lookup key, a config prefix part and a metric label; kebab-case keeps it one form everywhere.',
        fix: `Give the setup a kebab-case name: ${this.constructor.name}.create('orders-events'), or ${this.constructor.name}.create() for main.`,
      });
    }
    this.tech = tech;
    this.name = given;
    this._brokerTopics = this.topicCache('created topics');
    this._brokerWriters = this.topicCache('writers');
    this._sourceSettings = settings;
    this._libraryGiven = library;
    if ('options' in settings) {
      this._checkOptions(settings.options);
      this._checkScope(settings.options);
    }
  }

  /**
   * The view of the broker for the packages of leyyo.
   * @internal
   */
  get $leyyo(): BrokerBaseLeyyo<O> {
    this._leyyo ??= {
      options: () => this.resolved(),
      isEager: () => this._isEager(),
      isListening: () => this._areaSettings()?.listeners ?? this.resolved().listeners !== false,
      library: this._libraryGiven,
      setHooks: (own) => {
        this._brokerOwnHooks = own;
      },
      publish: (topic, input) => this._brokerPublish(topic, [input], true),
      subscribe: (options, service, instance) =>
        this._brokerSubscribe(options, true, service, instance),
      pauseReaders: (command) => this._pauseReaders(command),
      resumeReaders: (command) => this._resumeReaders(command),
      isClosed: () => this._brokerIsClosed,
      checkBytes: (topic) => {
        this._checkBytes(topic);
      },
      endpoints: () => this._brokerEndpoints(),
      onOpened: (listener) => {
        this._brokerOpenListeners.add(listener);
        return () => {
          this._brokerOpenListeners.delete(listener);
        };
      },
    };
    return this._leyyo;
  }

  /**
   * The options, resolved once: those given in code, or the values of the config, read after the
   * config is loaded. Drivers read them when they connect.
   * @throws {ConfigLoadError}, {DeveloperError} `leyyo.core.config.wrong-config`,
   * `leyyo.broker.invalid-options`, `leyyo.broker.unsupported-scope`.
   */
  protected resolved(): O {
    if (this._resolved === undefined) {
      const read = sourceSettings.read(this._sourceSettings, { area: 'broker', name: this.name });
      const options = 'options' in read ? read.options : this.toOptions(read.config);
      this._checkOptions(options);
      if (!('options' in read)) {
        // Options in code were checked at attach; a driver may turn the config's values.
        this._checkScope(options);
      }
      this._resolved = options;
    }
    return this._resolved;
  }

  /**
   * The options of a config: the config itself by default, since the config class implements the
   * options interface (`C` = `O`). A driver whose config differs (`dsr.3.5`) turns it here.
   */
  protected toOptions(values: C): O {
    return values as unknown as O;
  }

  /**
   * Refuses a `connectionScope` the driver does not run, and `eager: true` (option or driver key)
   * with `request`.
   * @throws {DeveloperError} `leyyo.broker.unsupported-scope`, `leyyo.broker.eager-request`.
   */
  private _checkScope(options: O): void {
    const scope = this._scopeOf(options);
    if (this.connectionScopes.includes(scope)) {
      if (scope === 'request' && options.eager === true) {
        this._refuseEagerRequest('eager');
      }
      return;
    }
    const driver = this.constructor.name;
    throw new DeveloperError(
      'leyyo.broker.unsupported-scope',
      `${driver} (${this.name}) does not run with the connection scope ${scope}`,
      {
        connection: this.name,
        driver: this.tech,
        scope,
        scopes: [...this.connectionScopes],
        hint: 'A client per request is for runtimes that forbid reusing a socket across requests (Cloudflare Workers); the drivers of Node.js open one client for the process.',
        fix: `Leave connectionScope out of the options of ${driver} (process), or use a driver that runs per request.`,
      },
    );
  }

  /**
   * Refuses opening a request-scoped connection at start: it has no request to belong to.
   * @throws {DeveloperError} `leyyo.broker.eager-request`.
   */
  private _refuseEagerRequest(source: 'eager' | 'BROKER_EAGER'): never {
    const driver = this.constructor.name;
    throw new DeveloperError(
      'leyyo.broker.eager-request',
      `${driver} (${this.name}) opens a client per request, so it cannot open at start`,
      {
        connection: this.name,
        driver: this.tech,
        source,
        hint: 'A connection of the request scope opens a client for each request and closes it with the request; at start there is no request, so eager has nothing to open.',
        fix:
          source === 'eager'
            ? `Leave eager out of the options and the config of ${driver} (${this.name}), or leave connectionScope out (process).`
            : `Leave BROKER_EAGER out where ${this.name} runs per request, or leave connectionScope out of its options (process).`,
      },
    );
  }

  /**
   * Refuses a consumer in `pull` mode on a broker of the request scope, as the listener pool does:
   * it is held open for longer than the one request its client lives for.
   * @throws {DeveloperError} `leyyo.broker.request-inbound`.
   */
  private _checkInboundScope(): void {
    if (this.connectionScope !== 'request') {
      return;
    }
    const driver = this.constructor.name;
    throw new DeveloperError(
      'leyyo.broker.request-inbound',
      `${driver} (${this.name}) opens a client per request, so subscribe cannot pull on it`,
      {
        connection: this.name,
        driver: this.tech,
        call: 'subscribe',
        hint: 'A consumer that pulls holds its client open until it stops; a broker of the request scope closes its client with each request, so the consumer would close with it.',
        fix: `Subscribe on a broker of the process scope (leave connectionScope out of ${this.name}), or give the consumer mode: 'push' and hand its messages in from the platform.`,
      },
    );
  }

  /** The `connectionScope` of the options; `process` without it. */
  private _scopeOf(options: O): BrokerConnectionScope {
    return options.connectionScope ?? 'process';
  }

  /**
   * The client of the driver's library once the broker is open.
   * @param value the client, `undefined` while the broker is not open.
   * @param subject what is missing, for the message (`Kafka client`).
   * @throws {DeveloperError} `leyyo.broker.not-open` when `value` is `undefined`.
   */
  protected requireOpen<T>(value: T | undefined, subject: string): T {
    if (value === undefined) {
      throw new DeveloperError(
        'leyyo.broker.not-open',
        `No ${subject} before the broker is connected`,
        {
          connection: this.name,
          driver: this.tech,
          hint: 'The client of the library is made when the broker connects: at bootstrap for a broker with listeners or eager, else on its first publish.',
          fix: 'Await broker.connect() before reading .native, read it after a publish, or open the broker at start with .configure({ eager: true }) (BROKER_EAGER=true).',
        },
      );
    }
    return value;
  }

  /**
   * Warns once per key that the options win over a value given to `.native(...)`.
   * @param own the values of the options; `undefined` ones override nothing.
   * @param native the settings given to `.native(...)`.
   * @param prefix put before the key in the message (`sns.` for one client of several).
   */
  protected warnOverridden(
    own: Readonly<Record<string, unknown>>,
    native: object | undefined,
    prefix = '',
  ): void {
    const given = native as Readonly<Record<string, unknown>> | undefined;
    for (const [key, value] of Object.entries(own)) {
      if (value !== undefined && given?.[key] !== undefined) {
        log.warn('an option of .native(...) is overridden by the options', {
          option: `${prefix}${key}`,
          broker: this.name,
          driver: this.tech,
        });
      }
    }
  }

  /** Waits for the serve outcome or stops promptly when the consumer is cancelled. */
  protected async whenActivated(outcome: Promise<boolean>, signal: AbortSignal): Promise<boolean> {
    if (signal.aborted) {
      return false;
    }
    const stopped = Promise.withResolvers<boolean>();
    const cancel = (): void => {
      stopped.resolve(false);
    };
    signal.addEventListener('abort', cancel, { once: true });
    try {
      const allowed = await Promise.race([outcome.catch(() => false), stopped.promise]);
      return allowed && !signal.aborted;
    } finally {
      signal.removeEventListener('abort', cancel);
    }
  }

  /** Waits `ms`, or less when `signal` aborts meanwhile; never rejects (`retryTool.wait`). */
  protected wait(ms: number, signal: AbortSignal): Promise<void> {
    return retryTool.wait(ms, signal);
  }

  /**
   * The wait after the `failures`-th failure in a row of a reconnect or a restart: 1 s, doubled
   * every time up to 30 s, spread by ±20 % so the pods that lost the broker together do not come
   * back together (`retryTool.delayOf` of `@leyyo/util-retry`).
   */
  protected retryDelayOf(failures: number): number {
    return retryTool.delayOf(RECONNECT_RETRY, failures);
  }

  /**
   * A cache per topic with the bound of `maxTopics` (`BrokerTopicCache`), for what a driver keeps
   * per topic. `onEvict` releases an evicted entry (closes a sender, flushes a publisher).
   * @param what what is cached, for the logs (`senders`).
   */
  protected topicCache<V>(
    what: string,
    onEvict?: (value: V, topic: string) => Promise<void> | void,
  ): BrokerTopicCache<V> {
    return new TopicCacheImpl<V>(
      { broker: this.name, cache: what },
      () => this.resolved().maxTopics ?? MAX_TOPICS,
      onEvict,
    );
  }

  /**
   * Runs one call of the driver within `callTimeoutMs` (`dsr.10.3`). Past it the call's `signal`
   * is aborted (for a library that takes one) and the call fails with `BrokerTimeoutError`; what it
   * still answers later goes to `onLate` (a consumer that started is stopped there), and a late
   * failure is dropped.
   * @param op the name of the call, for the error.
   * @throws {BrokerTimeoutError} When the call took longer.
   */
  protected async bounded<T>(
    op: string,
    work: (signal: AbortSignal) => Promise<T>,
    onLate?: (value: T) => Promise<void> | void,
  ): Promise<T> {
    const timeoutMs = this.resolved().callTimeoutMs ?? CALL_TIMEOUT_MS;
    const controller = new AbortController();
    const running = Promise.resolve().then(() => work(controller.signal));
    if (timeoutMs === 0) {
      return running;
    }
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      const first = await Promise.race([
        running.then((value) => ({ value })),
        new Promise<typeof LATE>((resolve) => {
          timer = setTimeout(() => {
            resolve(LATE);
          }, timeoutMs);
        }),
      ]);
      if (first !== LATE) {
        return first.value;
      }
    } finally {
      clearTimeout(timer);
    }
    const error = new BrokerTimeoutError({
      connection: this.name,
      driver: this.tech,
      op,
      timeoutMs,
    });
    controller.abort(error);
    running
      .then(
        (value) => onLate?.(value),
        () => undefined,
      )
      .catch((e: unknown) => {
        log.warn('what a timed-out call made later could not be released', e, {
          broker: this.name,
          driver: this.tech,
          op,
        });
      });
    throw error;
  }

  /**
   * `name` when it fits in `max` characters, else its start and a hash of the whole name, joined
   * with `separator`, within `max`.
   */
  protected static hashedNameOf(name: string, max: number, separator: string): string {
    if (name.length <= max) {
      return name;
    }
    const hash = createHash('sha256').update(name).digest('hex').slice(0, 8);
    return `${name.slice(0, max - hash.length - separator.length)}${separator}${hash}`;
  }

  /**
   * The name a dead letter keeps of the error that sent it there (`dlq-error`), as the answers name
   * it, so the other side revives it: an error class of Leyyo by `contractNames.nameOf` of
   * `@leyyo/core` (its FQN, else its class name with the warning `leyyo.core.fqn.missing`), a
   * revived error by the name it came with, a native one by its FQN or its name, and the type for a
   * value that is not an `Error`. For a driver that moves a message to the dead letters itself.
   */
  protected errorNameOf(error: unknown): string {
    if (!(error instanceof Error)) {
      return typeof error;
    }
    if (error.name !== error.constructor.name) {
      return error.name;
    }
    return error instanceof BaseError
      ? contractNames.nameOf(error.constructor as AnyClass)
      : (getFqn(error.constructor) ?? error.name);
  }

  /**
   * The headers a dead letter keeps (`_storedHeaders`): those without credentials. For a driver
   * that moves a message to the dead letters itself.
   */
  protected storedHeadersOf(headers: Readonly<Record<string, string>>): Record<string, string> {
    return this._storedHeaders(headers);
  }

  /** The text of a header value of a client: a string, a number, a boolean or UTF-8 bytes. */
  protected static headerTextOf(value: unknown): string | undefined {
    if (typeof value === 'string') {
      return value;
    }
    if (typeof value === 'number' || typeof value === 'boolean') {
      return String(value);
    }
    if (Buffer.isBuffer(value)) {
      return value.toString('utf8');
    }
    return Array.isArray(value) ? BrokerBase.headerTextOf(value[0]) : undefined;
  }

  /** What the driver does with its server: the `static direction` of its class. */
  get direction(): ConnectionDirection {
    return (this.constructor as { direction?: ConnectionDirection }).direction ?? 'mixed';
  }

  /**
   * The client of the driver's library, for what Leyyo does not offer. With `connectionScope`
   * `process` it is one object for the process; with `request` it may be the client of the
   * current request only: read it where it is used, never keep it in a field or across requests
   * (Workers refuse a socket of another request).
   * @throws {DeveloperError} `leyyo.broker.not-open` before the connection is open.
   */
  abstract get native(): N;

  /**
   * How long the client of the connection lives: `process` (default), one client opened once and
   * shared by every call until shutdown, so `native` is the same object for every call; `request`,
   * one client per request (an edge driver), so `native` belongs to the request that reads it and
   * is never kept beyond it. Read from the options, so after the config is loaded for a config
   * source.
   */
  get connectionScope(): BrokerConnectionScope {
    return this._scopeOf(this.resolved());
  }

  /**
   * The connection scopes the driver runs: `process` only; a driver that opens a client per
   * request adds `request`. Asked while the connection is built, so a getter, never a field.
   */
  protected get connectionScopes(): readonly BrokerConnectionScope[] {
    return PROCESS_SCOPE;
  }

  /** Whether the connection is open. */
  abstract get isConnected(): boolean;

  /**
   * Opens the connection: `BrokerHost` calls it at bootstrap for a broker with listeners or an
   * eager one, else its first call (a publish) does, after the config is loaded. An open broker
   * stays as it is; concurrent calls share one open. Once it is open, the hooks are told (`opened`): the broker's own
   * (`.hook(...)` of its setup) when it has any, else those of `brokers.hook(...)` and of every
   * data source.
   * @param signal aborts the open (the deadline of a shared first open, `CONNECTIONS_OPEN_TIMEOUT_MS`
   * of `@leyyo/core`): the driver gets it, and a connection that opens anyway is closed.
   * @throws {BrokerUnavailableError}, {BrokerAuthenticationError}, {BrokerTimeoutError} for an error of
   * the driver's library, its cause, as the driver maps it (`errorClassOf`).
   * @throws {BaseError} an error of leyyo as it is (`ConfigLoadError`, `DeveloperError`, ...).
   */
  async connect(signal?: AbortSignal): Promise<void> {
    if (this.isConnected) {
      return;
    }
    signal?.throwIfAborted();
    const epoch = this._brokerEpoch;
    // A late open (past `callTimeoutMs`) still ends as an open broker, told to the hooks.
    await this.bounded('connect', () => {
      if (epoch !== this._brokerEpoch || this._brokerOpenAbort?.signal.aborted) {
        throw new BrokerUnavailableError({
          connection: this.name,
          driver: this.tech,
          op: 'connect',
        });
      }
      if (this._brokerOpening === undefined) {
        const controller = new AbortController();
        this._brokerOpenAbort = controller;
        const opening =
          signal === undefined ? controller.signal : AbortSignal.any([signal, controller.signal]);
        this._brokerOpening = this._brokerOpen(epoch, opening).finally(() => {
          this._brokerOpening = undefined;
          this._brokerOpenAbort = undefined;
        });
      }
      return this._brokerOpening;
    });
  }

  /**
   * Stops the consumers, then closes the connection; the lifecycle calls it at shutdown. The hooks
   * are told (`closed`) when it was open. Called from a handler, it does not wait for that
   * handler's own consumer to stop (that would wait for itself). The driver's close of the
   * connection is given up after `callTimeoutMs` (`0`: no limit), with a warning.
   *
   * Without `timeoutMs` the consumers stop as they always did: each waits for its running
   * handlers, a handler that ignores its signal up to its own time limit. With `timeoutMs` (the
   * budget of a shutdown) the readers, the consumers and the driver's close each get a third of
   * it; a phase still running past its third is left behind with a warning.
   * @param timeoutMs the budget of the whole close; none for a close that waits for the handlers.
   */
  async close(timeoutMs?: number): Promise<void> {
    const phaseMs = timeoutMs === undefined ? undefined : Math.max(1, Math.floor(timeoutMs / 3));
    const callMs =
      this._resolved === undefined ? 0 : (this._resolved.callTimeoutMs ?? CALL_TIMEOUT_MS);
    // The driver's close: `callTimeoutMs` (`0` and a broker never opened: no limit) and the phase.
    const disconnectMs =
      callMs > 0 && (phaseMs === undefined || callMs <= phaseMs) ? callMs : phaseMs;
    this._brokerEpoch++;
    // The reason is what a driver's `signal.throwIfAborted()` throws: the opening `connect()`
    // rejects with a leyyo error, never with the platform's `AbortError`.
    this._brokerOpenAbort?.abort(
      new BrokerUnavailableError({ connection: this.name, driver: this.tech, op: 'connect' }),
    );
    this._brokerIsClosed = true;
    // A reader that is starting sees that it is gone and stops its consumer itself.
    const readers = [...this._brokerReaders];
    this._brokerReaders.clear();
    readers.forEach((r) => r.resuming?.abort());
    await this._waitForClosePhase(
      Promise.allSettled(readers.map((r) => r.queue)),
      phaseMs,
      'readers',
    );
    const consumers = [...this._brokerConsumers];
    this._brokerConsumers.clear();
    consumers.forEach(([, { controller, turns }]) => {
      controller.abort();
      this._stopTurns(turns);
    });
    // From a handler, its own consumer's stop waits for that handler: it is not waited for.
    const isFromHandler = consumers.some(([, { turns }]) => this._isOwnTurn(turns));
    await this._waitForClosePhase(
      Promise.allSettled(
        consumers.map(([c, { turns }]) => this._stopWire(c, this._isOwnTurn(turns))),
      ),
      phaseMs,
      'consumers',
    );
    this._brokerTopics.clear();
    const openedAt = this._brokerOpenedAt;
    this._brokerOpenedAt = undefined;
    // From here a driver may lose the leases of handlers still running because we disconnect.
    this._brokerLink.isLeft = true;
    this._brokerLink = { isLeft: false };
    const disconnectAbort = new AbortController();
    const closing = this._waitForClosePhase(
      Promise.resolve().then(() => this.disconnect(disconnectAbort.signal)),
      disconnectMs,
      'disconnect',
      disconnectAbort,
      disconnectMs !== undefined && disconnectMs === callMs,
    ).finally(() => {
      if (openedAt !== undefined) {
        sourceHookTool.closed(brokerHooks, {
          area: 'broker',
          tech: this.tech,
          name: this.name,
          openedAt,
          own: this._brokerOwnHooks,
        });
      }
    });
    if (isFromHandler) {
      // A library whose close waits for its consumers (RabbitMQ) would wait for this handler: the
      // close is begun, not waited for; the driver forgets its client at once, and a failure of
      // the close is logged.
      closing.catch((e: unknown) => {
        log.warn('a broker closed from its own handler did not close', e, {
          broker: this.name,
          driver: this.tech,
        });
      });
      return;
    }
    await closing;
  }

  /**
   * The health check of the broker (`inf.8.2`): the connection is open and the server answers one
   * cheap question of the driver (`pingServer`: a metadata call, a round trip), within
   * `callTimeoutMs`. A driver whose library has no such question only checks the connection.
   * @throws {BrokerUnavailableError} When the connection is not open or the server does not answer.
   * @throws {BrokerTimeoutError}, {BrokerQuotaError}, {BrokerAuthenticationError} as the driver
   * maps the error of the question.
   */
  async ping(): Promise<void> {
    if (!this.isConnected) {
      throw new BrokerUnavailableError({ connection: this.name, driver: this.tech, op: 'ping' });
    }
    if (this.pingServer === undefined) {
      return;
    }
    try {
      await this.bounded('ping', (signal) => this.pingServer?.(signal) ?? Promise.resolve());
    } catch (e) {
      throw this.mapError(e, 'ping');
    }
  }

  /**
   * The consumers of this pod and how they are doing, for the health check of the broker: those
   * of the application and Leyyo's own. A consumer is alive while it takes messages, whether or
   * not a handler runs; one paused by the hub is not down. The lag of a running consumer is read
   * where the driver can read it cheaply (`WireConsumer.lag`), within `callTimeoutMs`, and set on
   * the metric `broker_consumer_lag_messages`; one that cannot be read is left out, never a
   * failure.
   */
  async consumers(signal?: AbortSignal): Promise<readonly BrokerConsumerState[]> {
    const states: Promise<BrokerConsumerState>[] = [];
    const listed = new Set<Turns>();
    for (const reader of this._brokerReaders) {
      listed.add(reader.turns);
      const status: ConsumerStatus = reader.isStarting
        ? 'starting'
        : reader.isPaused
          ? this._pauseOf(reader) === undefined
            ? 'down'
            : 'paused'
          : reader.consumer === undefined
            ? 'down'
            : this._runningOf(reader.consumer);
      states.push(this._stateOf(reader.turns, status, reader.consumer, signal));
    }
    for (const [consumer, entry] of this._brokerConsumers) {
      if (!listed.has(entry.turns)) {
        states.push(this._stateOf(entry.turns, this._runningOf(consumer), consumer, signal));
      }
    }
    return Promise.all(states);
  }

  /** `running`, or `down` when the driver tells its consumer ended by itself. */
  private _runningOf(consumer: WireConsumer): ConsumerStatus {
    return consumer.isRunning?.() === false ? 'down' : 'running';
  }

  /** The state of one consumer, with its lag when it runs and the driver reads it. */
  private async _stateOf(
    turns: Turns,
    status: ConsumerStatus,
    consumer: WireConsumer | undefined,
    signal: AbortSignal | undefined,
  ): Promise<BrokerConsumerState> {
    const state: BrokerConsumerState = {
      group: turns.group,
      topics: turns.topics,
      status,
      handling: turns.active.size,
    };
    if (status !== 'running' || consumer?.lag === undefined || signal?.aborted === true) {
      return state;
    }
    try {
      const lag = await this.bounded(
        'lag',
        (own) =>
          consumer.lag?.(signal === undefined ? own : AbortSignal.any([own, signal])) ??
          Promise.resolve(0),
      );
      brokerMetrics.lag(this.name, turns.metricGroup, lag);
      return { ...state, lag };
    } catch {
      // The lag is a detail: a consumer whose lag could not be read is still reported.
      return state;
    }
  }

  /**
   * Publishes one message; the topic is created once when it is missing. The topic may be given
   * by its policy; a service outside its writers is warned about once, the message still goes.
   * @throws {DeveloperError} `leyyo.broker.invalid-topic`, `leyyo.broker.reserved-header`.
   * @throws {BrokerUnavailableError} When the broker does not take it.
   */
  async publish<D>(topic: MessagingTarget, input: PublishInput<D>): Promise<void> {
    await this.publishMany(topic, [input]);
  }

  /** Publishes messages of one topic together. */
  async publishMany<D>(topic: MessagingTarget, inputs: readonly PublishInput<D>[]): Promise<void> {
    await this._brokerPublish(topic, inputs, false);
  }

  /**
   * Declares that the service writes the topic, before its first message: the central
   * application learns of the producer at start (`@Publish` does it at bootstrap).
   * @throws {DeveloperError} `leyyo.broker.invalid-topic`, and `leyyo.core.messaging.not-allowed`
   * when the service is not among the writers of the topic's policy.
   */
  declare(topic: MessagingTarget): void {
    const name = messagingPolicyTool.nameOf(topic);
    this._checkTopic(name, false, false);
    messagingPolicyTool.checkDeclared('broker', topic, 'writer');
    const policy = messagingPolicyTool.policyOf(topic);
    // Kept, so a hook attached later still learns of it.
    if (this._brokerDeclared.size < MAX_DECLARED || this._brokerDeclared.has(name)) {
      this._brokerDeclared.set(name, policy);
    }
    messagingHookTool.declared(brokerHooks, this._writerEndpoint(name, policy));
  }

  /**
   * Starts a consumer of the group `<service>.<purpose>` (with the instance for a broadcast). Its
   * topics and their dead-letter topics are created when missing.
   * @throws {DeveloperError} `leyyo.broker.invalid-topic`, `leyyo.broker.invalid-purpose`, and
   * `leyyo.broker.request-inbound` for one in `pull` mode on a broker of the request scope.
   */
  async subscribe<D>(options: SubscribeOptions<D>): Promise<Subscription> {
    if ((options.mode ?? 'pull') === 'pull') {
      this._checkInboundScope();
    }
    return this._brokerSubscribe(options, false, undefined, undefined);
  }

  /**
   * Moves the dead letters of `<topic>.dlq` back to `<topic>`, with their key, data and headers
   * but without the `dlq-*` headers and the credentials (`logger.piiKeys()`), so the consumers of the topic try them again (a message that
   * fails again goes back to the dead letters). A dead letter past its deadline (`Deadline`) is
   * not moved, since it would not be run: it leaves the dead letters, warned about once and counted
   * with the result `expired` (in `expired` of the answer, never in `moved` or the limit).
   * Each one is sent before it leaves the dead letters:
   * a stop between the two sends it twice, never loses it. The group a letter failed in runs it
   * again though its ledger settled the event; the other groups drop it as a copy. Ends after
   * `limit` messages, when none came for `idleMs`, or at the first letter that failed again during
   * the replay: it stays, with those behind it, for a replay once the cause is fixed. Run by a person or a pipeline (`leyyo run broker.replay <topic>`),
   * once the cause of the failures is fixed; never by a service while it serves. In an isolated
   * worker it runs on the main thread's broker of the same name (`leyyo.broker.replay`), which
   * answers its result or its error; an abort of the worker's call never stops it there.
   *
   * With `id` only that letter goes back, wherever it stands, and only the group it failed in runs
   * it; the others stay as they are. It is sent before it is removed, so a send that fails leaves
   * it for another try. Calls for the letters of one topic run one after the other: a second call
   * for the same letter finds it gone.
   * @throws {DeveloperError} `leyyo.broker.invalid-topic` for a `.dlq` topic or an invalid one,
   * `leyyo.broker.invalid-options` for a limit or wait that is not a positive integer or options
   * that do not go together, `leyyo.broker.dead-letters-unsupported` for an `id` on a driver that
   * cannot select.
   * @throws {BrokerDeadLetterNotFoundError} When no letter has the `id`.
   * @throws {BrokerDeadLetterAmbiguousError} When several letters fit it.
   * @throws {BrokerUnavailableError} When the broker does not take them.
   */
  async replay(topic: string, options: ReplayOptions = {}): Promise<ReplayResult> {
    if (brokerRelay.isActive) {
      // An isolated worker replays through the main thread's open connection (common-1683).
      return brokerRelay.replay(this.name, topic, options);
    }
    this._checkTopic(topic, false, true);
    if (options.id !== undefined || options.group !== undefined) {
      return this._replayOne(topic, options);
    }
    const limit = options.limit ?? Number.POSITIVE_INFINITY;
    const idleMs = options.idleMs ?? REPLAY_IDLE_MS;
    for (const [option, value] of [
      ['limit', options.limit],
      ['idleMs', options.idleMs],
    ] as const) {
      if (value !== undefined && (!Number.isSafeInteger(value) || value < 1)) {
        throw new DeveloperError(
          'leyyo.broker.invalid-options',
          `${option} of a replay is a positive integer`,
          {
            connection: this.name,
            driver: this.tech,
            option,
            value,
            hint: 'A replay moves at most limit dead letters and ends when none came for idleMs milliseconds.',
            fix: `Give ${option} as a whole number of 1 or more, e.g. replay(topic, { limit: 100, idleMs: 5000 }), or leave it out.`,
          },
        );
      }
    }
    const dlq = topic + DLQ;
    const replayGroup = this._replayGroup();
    let moved = 0;
    // The dead letters past their deadline: dropped, as a consumer of the topic would drop them.
    let expired = 0;
    // The ids of the letters moved: one met again failed again meanwhile, so the cause is not
    // fixed and moving it on would go round without an end.
    const movedIds = new Set<string>();
    let isOver = false;
    let finish: () => void = () => undefined;
    const done = new Promise<void>((resolve) => {
      finish = resolve;
    });
    let timer: ReturnType<typeof setTimeout> | undefined;
    const idle = (): void => {
      if (timer !== undefined) {
        clearTimeout(timer);
      }
      timer = setTimeout(finish, idleMs);
    };
    const consumer = await this._run(
      'replay',
      async (callSignal) => {
        await this._ensure([topic, dlq]);
        return this.consume({
          group: replayGroup,
          topics: [dlq],
          fromBeginning: true,
          isBroadcast: false,
          isKept: true,
          signal: callSignal,
          // The wait for the next dead letter starts once the partitions are there.
          onAssigned: () => {
            idle();
          },
          onMessage: async (_topic, wire) => {
            const failedAgain = wire.headers[REPLAY_ID_HEADER];
            if (!isOver && failedAgain !== undefined && movedIds.has(failedAgain)) {
              isOver = true;
              log.warn('a replayed dead letter failed again; the replay ends', {
                broker: this.name,
                driver: this.tech,
                topic,
                moved,
              });
              finish();
            }
            if (isOver || moved >= limit) {
              // Not handled: it stays among the dead letters for the next replay.
              throw new BrokerReplayEndedError({ connection: this.name, driver: this.tech, topic });
            }
            if (this._isLate(wire.headers)) {
              // On the topic it would not be run: acknowledged here, it leaves the dead letters.
              idle();
              expired++;
              this._expired(dlq, replayGroup, wire, 0, undefined);
              return;
            }
            moved++;
            idle();
            const headers = this._replayHeaders(wire.headers);
            const letterId = headers[REPLAY_ID_HEADER];
            if (letterId !== undefined) {
              // Before the send: a memory driver runs the consumers within it.
              movedIds.add(letterId);
            }
            try {
              await this.bounded('replay', () =>
                this.send(topic, [
                  {
                    ...(wire.key === undefined ? {} : { key: wire.key }),
                    value: wire.value,
                    headers,
                  },
                ]),
              );
            } catch (e) {
              moved--;
              log.error('a dead letter could not be moved back; it stays', e, {
                broker: this.name,
                driver: this.tech,
                topic,
              });
              throw e;
            }
            if (moved >= limit) {
              finish();
            }
          },
        });
      },
      (late) => late.stop(),
    );
    // `onAssigned` or a first dead letter may have started the wait while the consumer started;
    // it is never replaced, or its timer would be lost and end the replay early (broker-6).
    // A group joins before it reads: give the join its time, then wait idleMs from it.
    timer ??= setTimeout(
      finish,
      this.canAssignPartitions ? Math.max(idleMs, REPLAY_ASSIGN_MS) : idleMs,
    );
    try {
      await done;
    } finally {
      clearTimeout(timer);
      await consumer.stop();
    }
    log.info('dead letters replayed', {
      broker: this.name,
      driver: this.tech,
      topic,
      moved,
      expired,
    });
    return { topic, moved: Math.min(moved, limit), expired };
  }

  /** What the driver can do with single dead letters. */
  get deadLetterSupport(): DeadLetterSupport {
    return {
      canList: this.deadLetters !== undefined,
      canSelect: this.deadLetters?.remove !== undefined,
    };
  }

  /**
   * The dead letters of `<topic>.dlq`, oldest first, without consuming or hiding one: the id,
   * group, error and size of each, never its data, key or headers. The ones `replay` moved back
   * are left out. In an isolated worker it runs on the main thread's broker of the same name.
   * @throws {DeveloperError} `leyyo.broker.invalid-topic`, `leyyo.broker.invalid-options` for a
   * limit that is not 1 to 100, and `leyyo.broker.dead-letters-unsupported` for a driver that
   * cannot show a message without taking it.
   * @throws {BrokerUnavailableError} When the broker does not answer.
   */
  async listDeadLetters(
    topic: string,
    options: DeadLetterListOptions = {},
  ): Promise<DeadLetterPage> {
    if (brokerRelay.isActive) {
      return brokerRelay.listDeadLetters(this.name, topic, options);
    }
    this._checkTopic(topic, false, true);
    const limit = options.limit ?? deadLetterPicker.maxPage;
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > deadLetterPicker.maxPage) {
      throw this._invalidSelection(
        'limit',
        `limit of a list of dead letters is a whole number from 1 to ${String(deadLetterPicker.maxPage)}`,
        `Give limit as 1 to ${String(deadLetterPicker.maxPage)}, and read on with the cursor of the page before.`,
      );
    }
    if (options.cursor !== undefined && !/^\d+(?:[:,]\d+)*$/.test(options.cursor)) {
      throw this._invalidSelection(
        'cursor',
        'cursor of a list of dead letters is the one of the page before',
        'Pass on page.cursor as it came, or leave it out for the first page.',
      );
    }
    const place = this._placeOf(topic);
    const { deadLetters } = this;
    if (deadLetters === undefined) {
      throw deadLetterPicker.unsupported(place, 'list');
    }
    const page = await this._run('dead-letters', () =>
      deadLetters.read(topic + DLQ, this._replayGroup(), options.cursor, limit),
    );
    const items = page.letters.map((l) => deadLetterPicker.describe(topic, l));
    return {
      items: options.group === undefined ? items : items.filter((i) => i.group === options.group),
      ...(page.next === undefined ? {} : { cursor: page.next }),
    };
  }

  /**
   * Removes one dead letter for good, and answers what it was; the others stay as they are. In an
   * isolated worker it runs on the main thread's broker of the same name.
   * @throws {DeveloperError} `leyyo.broker.invalid-topic`, `leyyo.broker.invalid-options` without
   * an id, and `leyyo.broker.dead-letters-unsupported` for a driver that cannot select.
   * @throws {BrokerDeadLetterNotFoundError} When no letter has the id.
   * @throws {BrokerDeadLetterAmbiguousError} When several letters fit it.
   */
  async discardDeadLetter(topic: string, selection: DeadLetterSelection): Promise<DeadLetter> {
    if (brokerRelay.isActive) {
      return brokerRelay.discardDeadLetter(this.name, topic, selection);
    }
    this._checkTopic(topic, false, true);
    return this._withLetter(topic, selection, async (letter, remove) => {
      if (!(await remove())) {
        // Another process took it between the look and the removal.
        throw new BrokerDeadLetterNotFoundError({ ...this._placeOf(topic), ...selection });
      }
      const found = deadLetterPicker.describe(topic, letter);
      log.info('a dead letter was discarded', {
        broker: this.name,
        driver: this.tech,
        topic,
        letterId: found.id,
        group: found.group,
      });
      return found;
    });
  }

  /** `replay` with an `id`. */
  private async _replayOne(topic: string, options: ReplayOptions): Promise<ReplayResult> {
    const { id, group } = options;
    if (id === undefined || options.limit !== undefined || options.idleMs !== undefined) {
      throw this._invalidSelection(
        id === undefined ? 'group' : 'id',
        'A replay takes a limit and idleMs, or an id with its group',
        "Replay one letter with replay(topic, { id: '...', group: '...' }), or many with replay(topic, { limit: 100 }).",
      );
    }
    return this._withLetter(
      topic,
      { id, ...(group === undefined ? {} : { group }) },
      async (letter, remove) => {
        const { message } = letter;
        const isLate = this._isLate(message.headers);
        if (isLate) {
          // On the topic it would not be run, as in a replay of all.
          this._expired(topic + DLQ, this._replayGroup(), message, 0, undefined);
        } else {
          await this._run('replay', async () => {
            await this._ensure([topic]);
            await this.send(topic, [
              {
                ...(message.key === undefined ? {} : { key: message.key }),
                value: message.value,
                headers: { ...this._replayHeaders(message.headers), [REPLAY_ONLY_HEADER]: '1' },
              },
            ]);
          });
        }
        await remove();
        log.info('a dead letter was replayed', {
          broker: this.name,
          driver: this.tech,
          topic,
          letterId: message.headers['dlq-id'],
          group: message.headers['dlq-group'],
          isExpired: isLate,
        });
        return { topic, moved: isLate ? 0 : 1, expired: isLate ? 1 : 0 };
      },
    );
  }

  /**
   * Runs `work` with the one letter a selection fits. One at a time per topic, so of two calls for
   * the same letter the second finds it gone instead of sending it twice.
   */
  private async _withLetter<T>(
    topic: string,
    selection: DeadLetterSelection,
    work: (letter: WireDeadLetter, remove: () => Promise<boolean>) => Promise<T>,
  ): Promise<T> {
    if (typeof selection.id !== 'string' || selection.id === '' || selection.group === '') {
      throw this._invalidSelection(
        selection.group === '' ? 'group' : 'id',
        'A dead letter is selected by its id, with its group when several letters fit',
        "Give the id of listDeadLetters(topic), e.g. { id: letter.id }, or the event-id with { group: 'billing-service.invoices' }.",
      );
    }
    const place = this._placeOf(topic);
    const { deadLetters } = this;
    if (deadLetters?.remove === undefined) {
      throw deadLetterPicker.unsupported(place, 'select');
    }
    const dlq = topic + DLQ;
    const before = this._selecting.get(dlq) ?? Promise.resolve();
    const run = before.then(async () => {
      const letter = await deadLetterPicker.pick(place, selection, (cursor) =>
        this._run('dead-letters', () =>
          deadLetters.read(dlq, this._replayGroup(), cursor, deadLetterPicker.maxPage),
        ),
      );
      return work(letter, () =>
        this._run(
          'dead-letters',
          async () => (await deadLetters.remove?.(dlq, letter.position)) === true,
        ),
      );
    });
    const settled = run.then(
      () => undefined,
      () => undefined,
    );
    this._selecting.set(dlq, settled);
    try {
      return await run;
    } finally {
      if (this._selecting.get(dlq) === settled) {
        this._selecting.delete(dlq);
      }
    }
  }

  private _placeOf(topic: string): DeadLetterPlace {
    return { connection: this.name, driver: this.tech, topic };
  }

  /** The group a replay reads the dead letters with. */
  private _replayGroup(): string {
    return `${systemInfo.serviceName ?? 'service'}.dlq-replay`;
  }

  private _invalidSelection(option: string, message: string, fix: string): DeveloperError {
    return new DeveloperError('leyyo.broker.invalid-options', message, {
      connection: this.name,
      driver: this.tech,
      option,
      hint: 'A single dead letter is named by its id; nothing falls back to the oldest one.',
      fix,
    });
  }

  /**
   * Creates topics that are missing; for setup commands and tests. In an isolated worker it runs
   * on the main thread's broker of the same name (`leyyo.broker.ensure-topics`).
   * @throws {DeveloperError} `leyyo.broker.invalid-topic`.
   * @throws {BrokerUnavailableError} When the broker does not take them.
   */
  async ensureTopics(topics: readonly string[]): Promise<void> {
    if (brokerRelay.isActive) {
      // An isolated worker creates them through the main thread's open connection (common-1683).
      await brokerRelay.ensureTopics(this.name, topics);
      return;
    }
    topics.forEach((t) => {
      this._checkTopic(t, true, false);
    });
    await this._run('ensureTopics', () => this._ensure(topics));
  }

  /**
   * Whether a consumer reads only after the driver assigned it its share (Kafka's partitions,
   * told by `onAssigned`); a replay then waits for that before it counts the idle time.
   */
  /**
   * The prefix of the CloudEvents attributes as headers, by the protocol binding of the driver:
   * `ce-` (HTTP, NATS, Pub/Sub, and the drivers without a binding of their own), `ce_` on Kafka,
   * `cloudEvents:` on AMQP (RabbitMQ, Service Bus).
   */
  protected readonly cloudEventsPrefix: string = 'ce-';
  protected readonly canAssignPartitions: boolean = false;

  /**
   * How the driver reads single dead letters; left out by one whose broker cannot show a message
   * without taking it.
   */
  protected readonly deadLetters?: WireDeadLetters;

  /** The end of the last call for a single dead letter, per `.dlq` topic (`_withLetter`). */
  private readonly _selecting = new Map<string, Promise<void>>();

  /**
   * Whether the driver carries a value of bytes (`WireMessage.value`) as it is, both ways; a driver
   * that does says so. On any other one a payload in a binary format is refused, at start and at
   * the publish (`leyyo.broker.unsupported-bytes`).
   */
  readonly canCarryBytes: boolean = false;

  /**
   * Checks, before a consumer starts, that the driver can wait `maxHandlingMs` for one message
   * (`WireConsumerOptions.maxHandlingMs`); a driver that cannot throws a `DeveloperError`.
   * Most servers keep a message as long as the driver extends it, so most drivers have none.
   */
  protected checkHandling?(maxHandlingMs: number, group: string): void;

  /**
   * The longest the base takes with one message: `retries + 1` tries at `timeoutMs` and the grace
   * of a timed-out try (`graceMs`, 0 when missing) each, and the waits between them, doubled every
   * time up to `maxDelayMs`.
   */
  protected static maxHandlingMsOf(retry: {
    readonly retries: number;
    readonly delayMs: number;
    readonly maxDelayMs: number;
    readonly timeoutMs: number;
    readonly graceMs?: number;
  }): number {
    let total = (retry.retries + 1) * (retry.timeoutMs + (retry.graceMs ?? 0));
    for (let attempt = 1; attempt <= retry.retries; attempt++) {
      total += Math.min(retry.delayMs * 2 ** (attempt - 1), retry.maxDelayMs);
    }
    return total;
  }

  /**
   * The error class of an error of the library: `BrokerQuotaError` (429) for a call the broker
   * throttled or a limit it reached, `BrokerTimeoutError` (504) for a call that ran out of time,
   * `BrokerMessageTooLargeError` (413) for a message larger than it takes (`dsr.10.2`).
   * `undefined` (and a driver without it) is `BrokerUnavailableError`, the only class that marks an
   * optional connection down (`dsr.10.1`).
   */
  protected errorClassOf?(e: unknown): BrokerErrorClass | undefined;

  /**
   * The error of the broker for an error of `op`: an error of the org stays as it is, any other
   * becomes the class of `errorClassOf`, with the error as its cause.
   */
  protected mapError(e: unknown, op: string): BaseError {
    if (e instanceof BaseError) {
      return e;
    }
    const cls = this.errorClassOf?.(e) ?? BrokerUnavailableError;
    return cls.from(e, { connection: this.name, driver: this.tech, op });
  }

  /**
   * Asks the server one cheap question for the health check (`ping`): a metadata call or a round
   * trip that reads and writes no data (`inf.3.4`); `signal` aborts it past `callTimeoutMs`. A
   * driver whose library has no such call leaves it out.
   */
  protected pingServer?(signal: AbortSignal): Promise<void>;

  /**
   * Opens the connection of the driver; `connect` calls it when the broker is not open. A driver
   * loads its library here (`await import(...)`, types with `import type`), so an application
   * whose broker never opens never loads it.
   */
  protected abstract open(signal?: AbortSignal): Promise<void>;
  /** Sends messages to a topic that exists. */
  protected abstract send(topic: string, messages: readonly WireMessage[]): Promise<void>;
  /** Creates the topics that do not exist. */
  protected abstract createTopics(topics: readonly string[]): Promise<void>;
  /** Starts a consumer of a group. */
  protected abstract consume(options: WireConsumerOptions): Promise<WireConsumer>;
  /** Closes the connection; consumers are stopped already. */
  protected abstract disconnect(signal?: AbortSignal): Promise<void>;

  /**
   * Whether the broker opens at start: `BROKER_EAGER`, else its own `eager`, else the driver's
   * default; never with the request scope, whose client opens per request.
   * @throws {DeveloperError} `leyyo.broker.eager-request` for `BROKER_EAGER=true` on a connection
   * of the request scope.
   */
  private _isEager(): boolean {
    const area = this._areaSettings()?.eager;
    const options = this.resolved();
    if (this._scopeOf(options) === 'request') {
      // A client per request never opens at start, whatever the driver's default says.
      if (area === true) {
        this._refuseEagerRequest('BROKER_EAGER');
      }
      return false;
    }
    return (
      area ??
      (options.eager ?? (this.constructor as { defaultEager?: boolean }).defaultEager) === true
    );
  }

  /** `BROKER_EAGER` and `BROKER_LISTENERS`, once the config is loaded. */
  private _areaSettings(): BrokerConfig | undefined {
    return config.isLoaded ? config.get(BrokerConfig) : undefined;
  }

  /**
   * Waits for one phase of a close (`dsr.10.3`): the readers, the consumers or the driver's close.
   * Without a limit it waits until the phase ends. Past the limit it stops waiting with one
   * warning and aborts `controller`; the driver forgot its client already, so a later `connect`
   * opens a new one, and a half-open socket never holds the shutdown until SIGKILL.
   * @param work the phase.
   * @param timeoutMs how long to wait for it; none: until it ends.
   * @param phase the name of the phase, for the warning.
   * @param controller aborted when the phase is given up.
   * @param isCallLimit whether the limit is `callTimeoutMs` (the warning says so), not the budget.
   */
  private async _waitForClosePhase(
    work: Promise<unknown>,
    timeoutMs: number | undefined,
    phase: string,
    controller?: AbortController,
    isCallLimit = false,
  ): Promise<void> {
    if (timeoutMs === undefined) {
      await work;
      return;
    }
    if (await timeLimits.outlasts(work, timeoutMs)) {
      controller?.abort();
      const message = isCallLimit
        ? 'a broker did not close within callTimeoutMs; the close is given up'
        : 'broker cleanup outlasted the close budget';
      log.warn(message, {
        broker: this.name,
        driver: this.tech,
        phase,
        timeoutMs,
      });
      return;
    }
    await work;
  }

  /**
   * Opens the driver, then tells the hooks. A broker closed meanwhile (`epoch`) is closed again:
   * a late open must not leave a connection behind.
   */
  private async _brokerOpen(epoch: number, signal: AbortSignal): Promise<void> {
    try {
      await this.open(signal);
    } catch (e) {
      // An aborted open ends with the reason of its abort, as the caller gave it.
      if (signal.aborted && e === signal.reason) {
        throw e;
      }
      throw this.mapError(e, 'connect');
    }
    if (epoch !== this._brokerEpoch) {
      await this.disconnect();
      throw new BrokerUnavailableError({ connection: this.name, driver: this.tech, op: 'connect' });
    }
    if (signal.aborted) {
      // The open was given up (its caller's signal); a driver whose library took no signal opened
      // anyway, and what it opened is closed.
      await closing.quietly(() => this.disconnect(), {
        area: 'broker',
        connection: this.name,
        what: 'connection of an open given up',
      });
      signal.throwIfAborted();
    }
    this._brokerOpenedAt = Date.now();
    this._brokerIsClosed = false;
    this._brokerTellOpened();
    for (const listener of [...this._brokerOpenListeners]) {
      try {
        listener();
      } catch (e) {
        log.warn('a listener of a broker open failed', e, { broker: this.name });
      }
    }
  }

  /**
   * Tells the hooks that the broker opened: its own when it has any, else those of
   * `brokers.hook(...)` and of every data source; `sourceHookTool` builds nothing without a hook.
   */
  private _brokerTellOpened(): void {
    let options: O;
    try {
      options = this.resolved();
    } catch (e) {
      log.warn('the opened hook of a broker could not be told', e, {
        broker: this.name,
        driver: this.tech,
      });
      return;
    }
    sourceHookTool.opened(brokerHooks, {
      area: 'broker',
      tech: this.tech,
      name: this.name,
      driver: this,
      settings: this._sourceSettings,
      options,
      library: this._libraryGiven,
      own: this._brokerOwnHooks,
    });
  }

  private async _brokerPublish<D>(
    target: MessagingTarget,
    inputs: readonly PublishInput<D>[],
    isLeyyo: boolean,
  ): Promise<void> {
    if (brokerRelay.isActive) {
      // An isolated worker publishes through the main thread's open connection (common-1463).
      await brokerRelay.publish(this.name, target, inputs, isLeyyo);
      return;
    }
    const topic = messagingPolicyTool.nameOf(target);
    this._checkTopic(topic, false, isLeyyo);
    if (!isLeyyo) {
      messagingPolicyTool.warnUsed('broker', target, 'writer');
    }
    if (inputs.length === 0) {
      return;
    }
    const messages = inputs.map((i) => this._wire(i, topic));
    // Leyyo's own topics (the hook transport) are outside the service's payload check.
    const check = isLeyyo ? undefined : brokerPayloadChecks.find(this.name);
    if (check !== undefined) {
      // Before anything is sent: a refused payload fails the whole call (broker-11).
      for (const [index, input] of inputs.entries()) {
        // Only an input a @Publish method built is known there (broker-11).
        const checkedType = checkedInputs.typeOf(input);
        const dataVersion = input.dataVersion ?? 1;
        const binary = check.binary?.has(topic, dataVersion) === true ? check.binary : undefined;
        if (binary !== undefined) {
          this._checkBytes(topic);
        }
        const added = await check.outgoing(topic, {
          data: input.data,
          dataVersion,
          headers: {},
          ...(checkedType === undefined ? {} : { checkedType }),
        });
        const message = messages[index];
        // The broker's own headers stay as it wrote them.
        const extra = Object.entries(added).filter(
          ([name]) => !RESERVED_HEADERS.includes(name.toLowerCase()),
        );
        if (message !== undefined && extra.length > 0) {
          messages[index] = {
            ...message,
            headers: { ...message.headers, ...Object.fromEntries(extra) },
          };
        }
        if (binary !== undefined) {
          await this._encode(binary, topic, messages, index, dataVersion);
        }
      }
    }
    await this._run('publish', async () => {
      await this._ensure([topic]);
      await this.send(topic, messages);
    });
    brokerMetrics.published(this.name, topic, messages.length);
    if (!isLeyyo) {
      this._writerOf(topic, messagingPolicyTool.policyOf(target))();
    }
  }

  /** Puts the binary form of a message, as the payload check writes it, in the place of its JSON. */
  private async _encode(
    binary: BrokerPayloadBinary,
    topic: string,
    messages: WireMessage[],
    index: number,
    dataVersion: number,
  ): Promise<void> {
    const message = messages[index];
    if (message === undefined) {
      return;
    }
    // Data that is no JSON at all (`undefined`) has no text; the format refuses it like a null.
    const json = typeof message.value === 'string' ? message.value : 'null';
    const encoded = await binary.encode(topic, { json, dataVersion });
    messages[index] = {
      ...message,
      value: encoded.value,
      headers: { ...message.headers, 'content-type': encoded.contentType },
    };
  }

  /**
   * Refuses a binary value the broker cannot carry: at start (a payload check asks it through its
   * carrier) and before each publish.
   * @throws {DeveloperError} `leyyo.broker.unsupported-bytes`, `leyyo.broker.structured-bytes`.
   */
  private _checkBytes(topic: string): void {
    if (!this.canCarryBytes) {
      throw this._bytesUnsupported(topic);
    }
    if (this._cloudEventsMode() === 'structured') {
      throw new DeveloperError(
        'leyyo.broker.structured-bytes',
        'A CloudEvent in structured mode does not hold a binary payload',
        {
          connection: this.name,
          driver: this.tech,
          topic,
          hint: 'In structured mode the value of the message is the JSON envelope of the CloudEvent with the data in it; the payload of this topic is written in a binary format (Avro, Protobuf).',
          fix: 'Use the binary mode of CloudEvents (BROKER_CLOUD_EVENTS=binary), which leaves the value to the payload, or write this topic as JSON.',
        },
      );
    }
  }

  /**
   * The value of a message as the text a driver without `canCarryBytes` sends; never an encoding
   * of bytes nobody asked for.
   * @throws {DeveloperError} `leyyo.broker.unsupported-bytes` for a binary value.
   */
  protected textOf(topic: string, message: WireMessage): string {
    if (typeof message.value !== 'string') {
      throw this._bytesUnsupported(topic);
    }
    return message.value;
  }

  private _bytesUnsupported(topic: string): DeveloperError {
    const driver = this.constructor.name;
    return new DeveloperError(
      'leyyo.broker.unsupported-bytes',
      `${driver} (${this.name}) carries text only, not the binary payload of ${topic}`,
      {
        connection: this.name,
        driver: this.tech,
        topic,
        hint: 'The body of a message of this broker is a text; Avro and Protobuf payloads are bytes, and writing them as text (base64) would be read by no other consumer of the format.',
        fix: 'Write the topic as JSON (the format json of @leyyo/broker-schema-registry), or publish it on a broker that carries bytes: Kafka, RabbitMQ, NATS JetStream, Pub/Sub or Service Bus.',
      },
    );
  }

  /**
   * The producer side of a topic, made on its first publish. At most `maxTopics`
   * are kept, the least recently used dropped first: topics per tenant or per device would grow
   * the map without end; a dropped one is made again on the next publish.
   */
  private _writerOf(topic: string, policy: MessagingPolicy | undefined): () => void {
    let marker = this._brokerWriters.get(topic);
    if (marker === undefined) {
      marker = messagingHookTool.observer(brokerHooks, this._writerEndpoint(topic, policy));
      this._brokerWriters.set(topic, marker);
    }
    return marker;
  }

  /** The endpoints of the living readers and of the declared writers; none after a close. */
  private _brokerEndpoints(): MessagingEndpointInput[] {
    if (this._brokerIsClosed) {
      return [];
    }
    const writers = [...this._brokerDeclared].map(([topic, policy]) =>
      this._writerEndpoint(topic, policy),
    );
    return [...[...this._brokerReaders].flatMap((r) => r.endpoints), ...writers];
  }

  /** The endpoint of the producer side of a topic. */
  private _writerEndpoint(
    topic: string,
    policy: MessagingPolicy | undefined,
  ): MessagingEndpointInput {
    return {
      area: 'broker',
      tech: this.tech,
      source: this.name,
      role: 'writer',
      target: topic,
      ...(policy === undefined ? {} : { policy }),
      own: this._brokerOwnHooks,
    };
  }

  private async _brokerSubscribe<D>(
    options: SubscribeOptions<D>,
    isLeyyo: boolean,
    service: string | undefined,
    instance: string | undefined,
  ): Promise<Subscription> {
    const targets: readonly MessagingTarget[] = Array.isArray(options.topics)
      ? (options.topics as readonly MessagingTarget[])
      : [options.topics as MessagingTarget];
    const policies = new Map<string, MessagingPolicy>();
    const topics = targets.map((t) => {
      const name = messagingPolicyTool.nameOf(t);
      this._checkTopic(name, true, isLeyyo);
      const policy = messagingPolicyTool.policyOf(t);
      if (policy !== undefined && !isLeyyo) {
        messagingPolicyTool.checkDeclared('broker', policy, 'reader');
        policies.set(name, policy);
      }
      return name;
    });
    if (!NAME.test(options.purpose)) {
      throw new DeveloperError('leyyo.broker.invalid-purpose', 'A purpose is kebab-case', {
        connection: this.name,
        driver: this.tech,
        purpose: options.purpose,
        hint: 'The purpose is the second part of the consumer group <service>.<purpose>; group names are kebab-case segments.',
        fix: "Give a kebab-case purpose: broker.subscribe({ topics, purpose: 'invoice-generator', handler }), or @Listener({ purpose: 'invoice-generator' }).",
      });
    }
    if (service !== undefined && !NAME.test(service)) {
      throw new DeveloperError('leyyo.broker.invalid-group', 'A group service is kebab-case', {
        connection: this.name,
        driver: this.tech,
        service,
        hint: 'The service is the first part of the consumer group <service>.<purpose>; group names are kebab-case segments.',
        fix: "Pass a kebab-case service name, e.g. brokerHookTransport(broker, { group: 'billing-service' }), or leave it out for the service's own name.",
      });
    }
    if (instance !== undefined && !NAME.test(instance)) {
      throw new DeveloperError('leyyo.broker.invalid-instance', 'A group instance is kebab-case', {
        connection: this.name,
        driver: this.tech,
        instance,
        hint: 'A broadcast group is <service>.<purpose>.<instance>, one per pod; group names are kebab-case segments.',
        fix: "Pass a kebab-case instance, e.g. brokerHookTransport(broker, { instance: 'orders-7d9f-x2k' }), or leave it out to use the pod's HOSTNAME.",
      });
    }
    const mode = this._modeOf(options, isLeyyo);
    const owner = service ?? systemInfo.serviceName ?? 'service';
    const group = [
      owner,
      options.purpose,
      ...(options.isBroadcast === true ? [instance ?? this._instance()] : []),
    ].join('.');
    this._checkLimits(options);
    const own = this.resolved();
    const timeoutMs = options.handlerTimeoutMs ?? own.handlerTimeoutMs ?? 60_000;
    const retry: RetryPolicy = {
      retries: options.retries ?? own.retries ?? 3,
      delayMs: options.retryDelayMs ?? own.retryDelayMs ?? 1000,
      maxDelayMs: options.retryMaxDelayMs ?? own.retryMaxDelayMs ?? 30_000,
      timeoutMs,
      graceMs: options.handlerGraceMs ?? own.handlerGraceMs ?? timeLimits.graceOf(timeoutMs),
    };
    const maxHandlingMs = BrokerBase.maxHandlingMsOf(retry);
    if (!isLeyyo && this._eventWindowMs() > 0) {
      // A missing @leyyo/cache or an unknown cache stops the subscribe, not its first message.
      await this._eventLedger();
    }
    if (mode === 'pull') {
      // A pushed message is held by the platform, not by a consumer of the driver.
      this.checkHandling?.(maxHandlingMs, group);
    }
    // The endpoints of the consumer, reported to the hooks (`docs/hooks.md`, section 7); Leyyo's
    // own topics are not, or every report would make another.
    const readers = new Map<string, () => void>();
    const endpoints = new Map<string, MessagingEndpointInput>();
    if (!isLeyyo) {
      for (const topic of topics) {
        const policy = policies.get(topic);
        const endpoint = {
          area: 'broker',
          tech: this.tech,
          source: this.name,
          role: 'reader',
          target: topic,
          group: [owner, options.purpose].join('.'),
          mode: options.isBroadcast === true ? 'broadcast' : 'shared',
          purpose: options.purpose,
          ...(options.reason === undefined ? {} : { reason: options.reason }),
          ...(policy === undefined ? {} : { policy }),
          own: this._brokerOwnHooks,
        } as const;
        messagingHookTool.declared(brokerHooks, endpoint);
        readers.set(topic, messagingHookTool.observer(brokerHooks, endpoint));
        endpoints.set(topic, endpoint);
      }
    }
    let assigned: () => void = () => undefined;
    const isAssigned =
      options.waitsForAssignment === true && this.canAssignPartitions
        ? new Promise<void>((resolve) => {
            assigned = resolve;
          })
        : undefined;
    const turns: Turns = {
      active: new Set(),
      group,
      metricGroup: [owner, options.purpose].join('.'),
      topics: [...topics],
    };
    // One message in a turn of the consumer, with its readers observed; answers how it ended.
    const run = (
      topic: string,
      wire: WireMessage,
      signal: AbortSignal,
      how: ConsumeMode,
    ): Promise<ConsumeResult | KeptDeadLetter | RetryLater> => {
      readers.get(topic)?.();
      const turn: Turn = { owner: turns, stopping: new AbortController() };
      turns.active.add(turn);
      return this._brokerTurns
        .run(turn, () =>
          this._handle(
            topic,
            group,
            wire,
            options.handler,
            retry,
            signal,
            turn.stopping.signal,
            how,
          ),
        )
        .finally(() => {
          turns.active.delete(turn);
        });
    };
    const pull = (signal: AbortSignal): Promise<WireConsumer> =>
      this._run(
        'subscribe',
        async (callSignal) => {
          await this._ensure([
            ...topics,
            ...topics.filter((t) => !t.endsWith(DLQ)).map((t) => t + DLQ),
          ]);
          return this.consume({
            group,
            topics,
            fromBeginning: options.fromBeginning === true,
            isBroadcast: options.isBroadcast === true,
            maxHandlingMs,
            ...(options.activationOutcome === undefined
              ? {}
              : { activationOutcome: options.activationOutcome }),
            signal: callSignal,
            onMessage: async (topic, wire) => {
              const result = await run(topic, wire, signal, PULLED);
              if (typeof result === 'object') {
                // A failed dead letter stays: the driver gives it back instead of acknowledging it.
                throw result.error;
              }
            },
            onAssigned: (topic, details) => {
              assigned();
              const endpoint = endpoints.get(topic);
              if (endpoint !== undefined) {
                messagingHookTool.assigned(brokerHooks, { ...endpoint, details });
              }
            },
          });
        },
        // A consumer that started after its call timed out must not keep reading.
        (late) => late.stop(),
      );
    const outcome = options.activationOutcome;
    let pushActive = outcome === undefined;
    if (mode === 'push' && outcome !== undefined) {
      void outcome.then(
        (started) => {
          pushActive = started;
        },
        () => {
          pushActive = false;
        },
      );
    }
    // A pushed consumer starts nothing of the driver: the platform's messages run in the process.
    const start =
      mode === 'push'
        ? (signal: AbortSignal): Promise<WireConsumer> => {
            const push = this._push((topic, wire, isSingleTry) =>
              pushActive
                ? run(topic, wire, signal, { isPushed: true, isSingleTry })
                : Promise.reject(
                    new BrokerUnavailableError({
                      connection: this.name,
                      driver: this.tech,
                      op: 'activation',
                    }),
                  ),
            );
            this._brokerPushes.set(push, push);
            return Promise.resolve(push);
          }
        : pull;
    if (isLeyyo) {
      const epoch = this._brokerEpoch;
      const controller = new AbortController();
      const consumer = await start(controller.signal);
      if (epoch !== this._brokerEpoch) {
        // The broker closed while the consumer started: it must not keep reading.
        controller.abort();
        await consumer.stop();
        throw new BrokerUnavailableError({
          connection: this.name,
          driver: this.tech,
          op: 'subscribe',
        });
      }
      this._brokerConsumers.set(consumer, { controller, turns });
      await this._assignment(isAssigned, group);
      return {
        group,
        topics: [...topics],
        stop: () => this._stopConsumer(consumer),
        deliver: () => Promise.reject(this._notPush(group)),
      };
    }
    // A reader of the application: the hub may pause it, and it starts paused when a pause holds.
    // It is known before it starts, so a pause or a close meanwhile reaches it.
    const reader: BrokerReader = {
      endpoints: [...endpoints.values()],
      turns,
      start,
      consumer: undefined,
      isPaused: false,
      isStarting: false,
      queue: Promise.resolve(),
    };
    this._brokerReaders.add(reader);
    // Set inside the queue, so kept in an object the compiler does not narrow.
    const started = { isStarted: false };
    try {
      await this._inQueue(reader, async () => {
        const held = this._pauseOf(reader);
        if (held === undefined) {
          started.isStarted = await this._startReader(reader);
        } else {
          reader.isPaused = true;
          this._tellPaused(reader, held, true);
        }
      });
    } catch (e) {
      this._brokerReaders.delete(reader);
      throw e;
    }
    if (started.isStarted) {
      await this._assignment(isAssigned, group);
    }
    return {
      group,
      topics: [...topics],
      deliver: async (target, messages, deliverOptions = {}) => {
        if (mode !== 'push') {
          throw this._notPush(group);
        }
        const topic = messagingPolicyTool.nameOf(target);
        if (!topics.includes(topic)) {
          throw new DeveloperError(
            'leyyo.broker.unknown-topic',
            `The consumer ${group} does not read ${topic}`,
            {
              connection: this.name,
              driver: this.tech,
              group,
              topic,
              topics,
              hint: 'A pushed message is handled by the consumer that reads its topic; this one was subscribed to other topics.',
              fix: `Deliver the message to the consumer of ${topic}, or add ${topic} to the topics of this one.`,
            },
          );
        }
        const isSingleTry = this._retryModeOf(deliverOptions) === 'single-try';
        this._checkPushed(group, messages);
        const consumer = reader.consumer;
        const push = consumer === undefined ? undefined : this._brokerPushes.get(consumer);
        if (push === undefined) {
          // Paused, stopped or closed: the platform delivers the messages again later.
          return messages.map(() => this._stoppedOutcome());
        }
        return push.deliver(topic, messages, isSingleTry);
      },
      stop: async () => {
        this._brokerReaders.delete(reader);
        reader.resuming?.abort();
        // A start under way stops its own consumer once it sees the reader is gone.
        await reader.queue;
        const consumer = reader.consumer;
        reader.consumer = undefined;
        if (consumer !== undefined) {
          await this._stopConsumer(consumer);
        }
      },
    };
  }

  /** Runs a start, a pause or a resume of a reader after the ones before it. */
  private _inQueue(reader: BrokerReader, work: () => Promise<void>): Promise<void> {
    const run = reader.queue.then(work);
    reader.queue = run.catch(() => undefined);
    return run;
  }

  /**
   * Starts the consumer of a reader; answers whether it runs. A reader that was stopped or paused
   * while the consumer started stops it at once.
   */
  private async _startReader(reader: BrokerReader): Promise<boolean> {
    const controller = new AbortController();
    let consumer: WireConsumer;
    reader.isStarting = true;
    try {
      consumer = await reader.start(controller.signal);
    } finally {
      reader.isStarting = false;
    }
    if (!this._brokerReaders.has(reader) || reader.isPaused) {
      controller.abort();
      await consumer.stop();
      return false;
    }
    reader.consumer = consumer;
    this._brokerConsumers.set(consumer, { controller, turns: reader.turns });
    return true;
  }

  /**
   * Stops a consumer: its waits between tries end first, so the stop does not wait for them. From
   * its own handler the consumer's stop is begun and not waited for (it waits for that handler).
   */
  private async _stopConsumer(consumer: WireConsumer): Promise<void> {
    const entry = this._brokerConsumers.get(consumer);
    entry?.controller.abort();
    if (entry !== undefined) {
      this._stopTurns(entry.turns);
    }
    this._brokerConsumers.delete(consumer);
    await this._stopWire(consumer, entry !== undefined && this._isOwnTurn(entry.turns));
  }

  /**
   * Stops a consumer of the driver. Called from one of its own handlers (`isOwn`), the driver's
   * stop waits for that handler to end, so it is begun and not waited for: it ends after the
   * handler, and a failure of it is logged.
   */
  private async _stopWire(consumer: WireConsumer, isOwn: boolean): Promise<void> {
    if (!isOwn) {
      await consumer.stop();
      return;
    }
    consumer.stop().catch((e: unknown) => {
      log.warn('a broker consumer stopped from its own handler did not stop', e, {
        broker: this.name,
        driver: this.tech,
      });
    });
  }

  /**
   * Aborts the running tries of a consumer that stops (their handlers' signals), so its stop does
   * not wait for their whole timeout. The caller's own try, when a handler stops its own consumer
   * or closes its broker, keeps running: it asked for the stop and ends by itself.
   */
  private _stopTurns(turns: Turns): void {
    const own = this._brokerTurns.getStore();
    for (const turn of turns.active) {
      if (turn !== own) {
        turn.stopping.abort(
          new BrokerUnavailableError({ connection: this.name, driver: this.tech, op: 'stop' }),
        );
      }
    }
  }

  /**
   * Whether the caller runs inside a handler of the subscription, on a message not handled yet: a
   * call of that handler, not one it left behind after it ended.
   */
  private _isOwnTurn(turns: Turns): boolean {
    const turn = this._brokerTurns.getStore();
    return turn?.owner === turns && turns.active.has(turn);
  }

  /** The pause of the hub that holds one of the reader's endpoints, when one does. */
  private _pauseOf(reader: BrokerReader): MessagingReaderCommand | undefined {
    for (const endpoint of reader.endpoints) {
      const held = messagingCommandTool.pauseOf('broker', endpoint);
      if (held !== undefined) {
        return held;
      }
    }
    return undefined;
  }

  /** Stops the consumers the command names; a consumer of several topics pauses as a whole. */
  private async _pauseReaders(command: MessagingReaderCommand): Promise<void> {
    for (const reader of [...this._brokerReaders]) {
      if (!reader.endpoints.some((e) => messagingCommandTool.matches(command, e))) {
        continue;
      }
      // A pause ends the tries of a failed resume; the next resume begins them again.
      reader.resuming?.abort();
      await this._inQueue(reader, async () => {
        if (reader.isPaused || !this._brokerReaders.has(reader)) {
          return;
        }
        reader.isPaused = true;
        const consumer = reader.consumer;
        reader.consumer = undefined;
        if (consumer !== undefined) {
          await this._stopConsumer(consumer);
        }
        this._tellPaused(reader, command, true);
      });
    }
  }

  /**
   * Starts again the paused consumers the command names, when no other pause holds them. A reader
   * that cannot start stays paused and is tried again in the background, with a growing wait
   * (`_retryResume`), so it never stays paused once nothing holds it; the other readers still
   * resume.
   */
  private async _resumeReaders(command: MessagingReaderCommand): Promise<void> {
    for (const reader of [...this._brokerReaders]) {
      if (!reader.endpoints.some((e) => messagingCommandTool.matches(command, e))) {
        continue;
      }
      await this._inQueue(reader, async () => {
        const result = await this._tryResume(reader, command);
        if (result !== undefined) {
          log.error('a paused reader could not start again; trying later', result, {
            broker: this.name,
            driver: this.tech,
          });
          this._retryResume(reader, command);
        }
      });
    }
  }

  /**
   * One try to start a paused reader again: `undefined` when it runs or need not (it is not paused,
   * gone, or a pause holds it), otherwise why it could not start. It stays paused then.
   */
  private async _tryResume(
    reader: BrokerReader,
    command: MessagingReaderCommand,
  ): Promise<unknown> {
    if (
      !reader.isPaused ||
      !this._brokerReaders.has(reader) ||
      this._pauseOf(reader) !== undefined
    ) {
      return undefined;
    }
    reader.isPaused = false;
    try {
      if (await this._startReader(reader)) {
        this._tellPaused(reader, command, false);
      }
      return undefined;
    } catch (e) {
      reader.isPaused = true;
      return (
        e ?? new BrokerUnavailableError({ connection: this.name, driver: this.tech, op: 'resume' })
      );
    }
  }

  /**
   * Tries to start a reader whose resume failed again in the background, with the growing wait of
   * `retryDelayOf`, until it runs, a pause holds it, it is stopped or the broker closes. Each
   * failure is logged.
   */
  private _retryResume(reader: BrokerReader, command: MessagingReaderCommand): void {
    if (reader.resuming !== undefined && !reader.resuming.signal.aborted) {
      return;
    }
    const controller = new AbortController();
    reader.resuming = controller;
    const signal = controller.signal;
    // Read anew after every await: the compiler would narrow `signal.aborted`.
    const isStopped = (): boolean => signal.aborted;
    void (async () => {
      for (let failures = 1; !isStopped(); failures++) {
        await this.wait(this.retryDelayOf(failures), signal);
        if (isStopped()) {
          return;
        }
        const state = { isDone: false };
        await this._inQueue(reader, async () => {
          if (isStopped()) {
            state.isDone = true;
            return;
          }
          const result = await this._tryResume(reader, command);
          if (result === undefined) {
            state.isDone = true;
            if (!reader.isPaused) {
              log.info('a paused reader started again', { broker: this.name, driver: this.tech });
            }
            return;
          }
          log.warn('a paused reader could not start again; trying later', result, {
            broker: this.name,
            driver: this.tech,
            failures,
          });
        }).catch(() => undefined);
        if (state.isDone) {
          return;
        }
      }
    })().finally(() => {
      if (reader.resuming === controller) {
        reader.resuming = undefined;
      }
    });
  }

  /** Reports the new state of every endpoint of a reader. */
  private _tellPaused(
    reader: BrokerReader,
    command: MessagingReaderCommand,
    isPaused: boolean,
  ): void {
    const change = {
      ...(command.reason === undefined ? {} : { reason: command.reason }),
      ...(command.by === undefined ? {} : { by: command.by }),
    };
    for (const endpoint of reader.endpoints) {
      if (isPaused) {
        messagingHookTool.paused(brokerHooks, endpoint, change);
      } else {
        messagingHookTool.resumed(brokerHooks, endpoint, change);
      }
    }
  }

  /**
   * The delivery mode of a consumer.
   * @throws {DeveloperError} `leyyo.broker.invalid-options` for another mode, or for a pushed
   * broadcast or consumer of Leyyo's own topics.
   */
  private _modeOf(options: SubscribeOptions<never>, isLeyyo: boolean): DeliveryMode {
    const mode = options.mode ?? 'pull';
    if (!(DeliveryModeItems as readonly string[]).includes(mode)) {
      throw new DeveloperError('leyyo.broker.invalid-options', "A mode is 'pull' or 'push'", {
        connection: this.name,
        driver: this.tech,
        option: 'mode',
        value: mode,
        hint: 'pull starts a consumer of the driver; push takes the messages a platform hands over through deliver(...).',
        fix: "Give mode: 'pull' (the default) or 'push': subscribe({ topics, purpose, mode: 'push', handler }), or listeners.useMode('push').",
      });
    }
    if (mode === 'push' && (options.isBroadcast === true || isLeyyo)) {
      throw new DeveloperError(
        'leyyo.broker.invalid-options',
        options.isBroadcast === true
          ? 'A pushed consumer is no broadcast'
          : "Leyyo's own topics are not pushed",
        {
          connection: this.name,
          driver: this.tech,
          option: options.isBroadcast === true ? 'isBroadcast' : 'mode',
          hint: "A platform pushes a message to one place, never to every instance; Leyyo's own topics (the hook transport) are read by a consumer of the driver.",
          fix: 'Leave isBroadcast out of a consumer of mode push (a broadcast stays pulled), and leave mode out where Leyyo subscribes.',
        },
      );
    }
    return mode;
  }

  /**
   * The retry mode of a delivery; `single-try` when not given.
   * @throws {DeveloperError} `leyyo.broker.invalid-options` for another mode.
   */
  private _retryModeOf(options: DeliverOptions): RetryMode {
    const mode = options.retryMode ?? 'single-try';
    if (!(RetryModeItems as readonly string[]).includes(mode)) {
      throw new DeveloperError(
        'leyyo.broker.invalid-options',
        "A retry mode is 'single-try' or 'in-process'",
        {
          connection: this.name,
          driver: this.tech,
          option: 'retryMode',
          value: mode,
          hint: 'single-try gives a failed try back for the platform to deliver again; in-process tries it again here, waiting between the tries.',
          fix: "Give retryMode: 'single-try' (the default) where the platform retries, or 'in-process' where it delivers a message once.",
        },
      );
    }
    return mode;
  }

  /** The error of a `deliver` to a consumer that takes its messages from the broker itself. */
  private _notPush(group: string): DeveloperError {
    return new DeveloperError(
      'leyyo.broker.not-push',
      'The consumer takes its messages from the broker itself',
      {
        connection: this.name,
        driver: this.tech,
        group,
        hint: 'A consumer of mode pull reads through the driver; a message pushed to it as well could be handled twice.',
        fix: "Subscribe it with mode: 'push' (or listeners.useMode('push') before the start) where the platform pushes the messages.",
      },
    );
  }

  /**
   * Checks the messages a platform pushed: built by a host from the platform's messages, so every
   * field is checked, not trusted.
   * @throws {DeveloperError} `leyyo.broker.invalid-options`.
   */
  private _checkPushed(group: string, messages: readonly WireMessage[]): void {
    const isText = (value: unknown): boolean => value === undefined || typeof value === 'string';
    const isValid =
      Array.isArray(messages) &&
      messages.every((given: unknown) => {
        if (typeof given !== 'object' || given === null) {
          return false;
        }
        const m = given as Partial<WireMessage>;
        const headers: unknown = m.headers;
        return (
          (typeof m.value === 'string' || (m.value as unknown) instanceof Uint8Array) &&
          typeof headers === 'object' &&
          headers !== null &&
          Object.values(headers).every((h) => typeof h === 'string') &&
          isText(m.key) &&
          isText(m.messageId) &&
          (m.deliveryCount === undefined ||
            (Number.isSafeInteger(m.deliveryCount) && m.deliveryCount >= 1)) &&
          (m.leaseLost === undefined || m.leaseLost instanceof AbortSignal) &&
          (m.writeCallFields === undefined || typeof m.writeCallFields === 'function')
        );
      });
    if (!isValid) {
      throw new DeveloperError('leyyo.broker.invalid-options', 'Pushed messages are WireMessages', {
        connection: this.name,
        driver: this.tech,
        group,
        option: 'messages',
        hint: 'A host builds each pushed message from the platform: value the JSON body as text (bytes for a binary format), headers a record of strings, key and messageId text, deliveryCount the delivery of this message from 1.',
        fix: 'listeners.deliver({ topic, messages: batch.messages.map((m) => ({ value: JSON.stringify(m.body), headers: {}, messageId: m.id, deliveryCount: m.attempts })) }).',
      });
    }
  }

  /** The answer for a pushed message no consumer runs now: given back, delivered again later. */
  private _stoppedOutcome(): DeliveryOutcome {
    return {
      isAcked: false,
      error: new BrokerUnavailableError({ connection: this.name, driver: this.tech, op: 'stop' }),
    };
  }

  /**
   * The consumer of `mode: 'push'`: runs the messages handed to it one after another; its stop
   * takes no more and waits for the ones running (their signals are aborted by the stop of the
   * reader, `_stopTurns`), and the messages not begun are given back at once.
   */
  private _push(
    handle: (
      topic: string,
      wire: WireMessage,
      isSingleTry: boolean,
    ) => Promise<ConsumeResult | KeptDeadLetter | RetryLater>,
  ): BrokerPush {
    const running = new Set<Promise<unknown>>();
    const state = { isStopped: false };
    const one = async (
      topic: string,
      wire: WireMessage,
      isSingleTry: boolean,
    ): Promise<DeliveryOutcome> => {
      if (state.isStopped) {
        return this._stoppedOutcome();
      }
      const handled = handle(topic, wire, isSingleTry);
      running.add(handled);
      try {
        const result = await handled;
        if (typeof result === 'string') {
          return { isAcked: true, result };
        }
        return result.kind === 'kept'
          ? { isAcked: false, result: 'kept', error: result.error }
          : { isAcked: false, error: result.error, retryDelayMs: result.retryDelayMs };
      } catch (e) {
        // Not settled (a stop, a lost lease, an overrun, a dead letter that could not be sent):
        // the base logged why, the platform delivers it again.
        return { isAcked: false, error: e };
      } finally {
        running.delete(handled);
      }
    };
    return {
      deliver: async (topic, messages, isSingleTry) => {
        const outcomes: DeliveryOutcome[] = [];
        // One after another, as a consumer of the driver keeps the order of a key.
        for (const wire of messages) {
          outcomes.push(await one(topic, wire, isSingleTry));
        }
        return outcomes;
      },
      stop: async () => {
        state.isStopped = true;
        await Promise.allSettled([...running]);
      },
    };
  }

  /**
   * Whether a message is past its deadline, read in a context of its own: `fromMessage` also sets
   * the deadline of the active context, which here may be the caller's (a replay, a memory driver).
   */
  private _isLate(headers: Readonly<Record<string, string>>): boolean {
    if (headerAliases.find(headers, callDeadline.messageHeader) === undefined) {
      return false;
    }
    return asl.run('event', () => callDeadline.fromMessage(headers)) === 0;
  }

  /**
   * The one line and the count of a message given up past its deadline (`Deadline`): a warning
   * with the failure of its last try, when it had one, and the result `expired` of
   * `broker_messages_consumed_total`, without a duration, since no handling ended. Written in the
   * running context: the event context of the message, or the replay's.
   */
  private _expired(
    topic: string,
    group: string,
    wire: WireMessage,
    attempts: number,
    failure: unknown,
  ): void {
    const fields = {
      broker: this.name,
      driver: this.tech,
      topic,
      group,
      attempts,
      deadline: (headerAliases.find(wire.headers, callDeadline.messageHeader) ?? '').slice(0, 32),
    };
    const line = 'a broker message past its deadline is not handled';
    if (failure === undefined) {
      log.warn(line, fields);
    } else {
      log.warn(line, failure, fields);
    }
    brokerMetrics.consumed(this.name, topic, 'expired');
  }

  private async _ensure(topics: readonly string[]): Promise<void> {
    const missing = topics.filter((t) => !this._brokerTopics.has(t));
    if (missing.length > 0) {
      await this.createTopics(missing);
      missing.forEach((t) => {
        this._brokerTopics.set(t, true);
      });
    }
  }

  private _wire<D>(input: PublishInput<D>, topic: string): WireMessage {
    const own = input.headers ?? {};
    const mode = this._cloudEventsMode();
    const prefix = this.cloudEventsPrefix.toLowerCase();
    for (const name of Object.keys(own)) {
      const lower = name.toLowerCase();
      if (RESERVED_HEADERS.includes(lower) || (mode !== 'off' && lower.startsWith(prefix))) {
        throw new DeveloperError('leyyo.broker.reserved-header', 'The broker writes this header', {
          connection: this.name,
          driver: this.tech,
          header: name,
          hint: `The broker writes ${RESERVED_HEADERS.join(', ')} itself; a header of the caller would break correlation, versions or dead letters.`,
          fix: `Remove the ${name} header from headers; give the version as dataVersion, the key as key and the deadline as deadline: publish(topic, { key, data, dataVersion: 2 }).`,
        });
      }
    }
    const dataVersion = input.dataVersion ?? 1;
    if (!Number.isSafeInteger(dataVersion) || dataVersion < 1) {
      throw new DeveloperError(
        'leyyo.broker.invalid-data-version',
        'A data version is a positive integer',
        {
          connection: this.name,
          driver: this.tech,
          dataVersion,
          hint: 'The data version tells consumers which shape the payload has; it starts at 1 and grows with each breaking change. A consumer reads every version and may handle several; only a message whose data-version is not a positive integer goes to the dead letters untried.',
          fix: 'Give a whole number of 1 or more: publish(topic, { data, dataVersion: 2 }), or leave it out for 1.',
        },
      );
    }
    const headers: Record<string, string> = {
      ...own,
      'content-type': 'application/json',
      'data-version': String(dataVersion),
    };
    correlation.toEvent(headers);
    propagation.toHeaders(headers);
    if (input.deadline !== undefined) {
      // The time given for this message; the deadline of the publishing call is never written.
      callDeadline.toMessage(headers, input.deadline);
    }
    const key = input.key === undefined ? {} : { key: input.key };
    if (mode === 'off') {
      return { ...key, value: JSON.stringify(input.data), headers };
    }
    const attributes: Record<string, string> = {
      specversion: '1.0',
      id: headers[EVENT_ID_HEADER] ?? randomUUID(),
      source: `/${systemInfo.serviceName ?? 'service'}`,
      type: input.type ?? topic,
      time: new Date().toISOString(),
      datacontenttype: 'application/json',
      dataversion: String(dataVersion),
    };
    if (mode === 'binary') {
      // The content type of the data is the `content-type` header in binary mode.
      for (const [name, value] of Object.entries(attributes)) {
        if (name !== 'datacontenttype') {
          headers[`${this.cloudEventsPrefix}${name}`] = value;
        }
      }
      return { ...key, value: JSON.stringify(input.data), headers };
    }
    headers['content-type'] = STRUCTURED_TYPE;
    return { ...key, value: JSON.stringify({ ...attributes, data: input.data }), headers };
  }

  /** The CloudEvents mode: `BROKER_CLOUD_EVENTS`, the broker's own, else `off`. */
  private _cloudEventsMode(): CloudEventsMode {
    return this._areaSettings()?.cloudEvents ?? this.resolved().cloudEvents ?? 'off';
  }

  /**
   * The data and the version of a message: Leyyo's own (`data-version`), a CloudEvent in binary
   * mode (the version of the `dataversion` attribute when `data-version` is missing), or one in
   * structured mode, whose attributes are added to the headers with the driver's prefix.
   * @throws {SyntaxError} when the body is no JSON (the caller sends it to the dead letters).
   */
  private _decode(wire: WireMessage): {
    data: unknown;
    version: string | undefined;
    headers: Readonly<Record<string, string>>;
  } {
    const prefix = this.cloudEventsPrefix;
    if (typeof wire.value !== 'string') {
      // A binary format: the payload check reads it, inside the try (`_decodeBytes`).
      return {
        data: undefined,
        version: wire.headers['data-version'] ?? wire.headers[`${prefix}dataversion`],
        headers: wire.headers,
      };
    }
    const type = wire.headers['content-type'] ?? '';
    if (type.toLowerCase().startsWith(STRUCTURED_TYPE)) {
      const event: unknown = JSON.parse(wire.value);
      const fields =
        typeof event === 'object' && event !== null ? (event as Record<string, unknown>) : {};
      const headers: Record<string, string> = { ...wire.headers };
      for (const [name, value] of Object.entries(fields)) {
        if (name !== 'data' && name !== 'data_base64' && typeof value === 'string') {
          headers[`${prefix}${name}`] = value;
        }
      }
      const version = fields['dataversion'];
      return {
        data: fields['data'],
        version:
          wire.headers['data-version'] ?? (typeof version === 'string' ? version : undefined),
        headers,
      };
    }
    return {
      data: JSON.parse(wire.value),
      version: wire.headers['data-version'] ?? wire.headers[`${prefix}dataversion`],
      headers: wire.headers,
    };
  }

  /**
   * The data of a binary value, read by the payload check of the broker; a dead letter is read
   * too, though never checked.
   * @throws {BrokerValueBinaryError} When nothing reads it.
   */
  private _decodeBytes(
    topic: string,
    value: Uint8Array,
    dataVersion: number,
    headers: Readonly<Record<string, string>>,
  ): Promise<unknown> {
    const decoded = brokerPayloadChecks
      .find(this.name)
      ?.binary?.decode(topic, { value, dataVersion, headers });
    return (
      decoded ??
      Promise.reject(
        new BrokerValueBinaryError({ connection: this.name, driver: this.tech, topic }),
      )
    );
  }

  /**
   * Runs the handler with retries; at the end the message goes to the dead letters. Answers how it
   * ended, counted in the metrics; a failed try of `single-try` given back is not counted, as a
   * message that comes again is not.
   */
  private async _handle<D>(
    topic: string,
    group: string,
    wire: WireMessage,
    handler: (message: BrokerMessage<D>) => Promise<void>,
    retry: RetryPolicy,
    signal: AbortSignal,
    stopping: AbortSignal,
    how: ConsumeMode,
  ): Promise<ConsumeResult | KeptDeadLetter | RetryLater> {
    if (
      wire.headers[REPLAY_ONLY_HEADER] !== undefined &&
      wire.headers[REPLAY_GROUP_HEADER] !== group &&
      !topic.endsWith(DLQ)
    ) {
      // Replayed by its id for the group it failed in: no handler ran, so nothing is counted.
      log.debug('a dead letter replayed for another group is skipped', { topic, group });
      return 'ok';
    }
    const eventId = this._eventIdOf(wire, group);
    let claim: string | undefined;
    if (eventId !== undefined) {
      const signals = [signal, stopping, ...(wire.leaseLost === undefined ? [] : [wire.leaseLost])];
      const found = await this._claimEvent(topic, group, eventId, retry, signals, how);
      if (typeof found === 'object') {
        return found;
      }
      if (found === 'finished') {
        // A second copy: no handler ran, so nothing is counted as consumed.
        return 'ok';
      }
      claim = found;
    }
    const startedAt = performance.now();
    let result: ConsumeResult | KeptDeadLetter | RetryLater;
    try {
      const held = claim;
      result = await brokerEventScope.within(
        eventId === undefined || held === undefined
          ? {}
          : { finish: (tx) => this._finishJoined(topic, group, eventId, held, tx) },
        () => this._consume(topic, group, wire, handler, retry, signal, stopping, how),
      );
    } catch (e) {
      // It comes again (given back, a stop, a lost lease): its next delivery claims it again.
      if (eventId !== undefined && claim !== undefined) {
        await this._releaseEvent(topic, group, eventId, claim);
      }
      throw e;
    }
    if (eventId !== undefined && claim !== undefined) {
      if (typeof result === 'string') {
        // Settled: handled, given up past its deadline, or in the dead letters, where a copy
        // would only follow it.
        await this._finishEvent(topic, group, eventId);
      } else {
        await this._releaseEvent(topic, group, eventId, claim);
      }
    }
    const seconds = (performance.now() - startedAt) / 1000;
    if (result === 'expired') {
      // Counted where it was given up (`_expired`), without a duration.
      return result;
    }
    if (typeof result === 'string') {
      brokerMetrics.consumed(this.name, topic, result, seconds);
    } else if (result.kind === 'kept') {
      brokerMetrics.consumed(this.name, topic, 'kept', seconds);
    }
    return result;
  }

  /**
   * Where the broker remembers the events of its listeners: the ledger attached to its name
   * (`brokerEventLedgers`), else the cache connection `eventLedger` names (or
   * `BROKER_EVENT_LEDGER`), else the memory of the process. Made once.
   * @throws {DeveloperError} `leyyo.broker.event-ledger-missing` without `@leyyo/cache`;
   * `leyyo.cache.not-found` for a cache never attached.
   */
  private _eventLedger(): Promise<BrokerEventLedger> {
    if (this._brokerLedger === undefined) {
      const attached = brokerEventLedgers.find(this.name);
      const name = this.resolved().eventLedger ?? this._areaSettings()?.eventLedger;
      let made: Promise<BrokerEventLedger>;
      if (attached !== undefined) {
        made = Promise.resolve(attached);
      } else if (name === undefined) {
        made = Promise.resolve(createMemoryEventLedger());
      } else {
        made = createCacheEventLedger(this.name, name, this.tech);
      }
      // A failed one is made again on its next use (the cache may be attached later in a test).
      this._brokerLedger = made.catch((e: unknown) => {
        this._brokerLedger = undefined;
        throw e;
      });
    }
    return this._brokerLedger;
  }

  /** How long a settled event is remembered (`eventWindowMs`); 0 when it is off. */
  private _eventWindowMs(): number {
    return this.resolved().eventWindowMs ?? DEFAULT_EVENT_WINDOW_MS;
  }

  /**
   * The `event-id` of a message when the ledger is on, else `undefined`. Dead letters keep theirs:
   * a topic of its own. For the group a replayed dead letter failed in it is the id of the letter
   * (`_replayHeaders`), since that group settled the event itself.
   */
  private _eventIdOf(wire: WireMessage, group: string): string | undefined {
    const eventId = wire.headers[EVENT_ID_HEADER];
    if (eventId === undefined || eventId === '' || this._eventWindowMs() === 0) {
      return undefined;
    }
    const replayId = wire.headers[REPLAY_ID_HEADER];
    return replayId !== undefined && replayId !== '' && wire.headers[REPLAY_GROUP_HEADER] === group
      ? replayId
      : eventId;
  }

  /**
   * Claims the event of a message for every try of its delivery (`maxHandlingMsOf`). Answers the
   * claim when the message runs and `finished` when its event was settled: the copy is dropped,
   * logged and counted.
   *
   * An event another delivery holds is not settled: that delivery may die, and this copy may be
   * the only one left, so it is never acknowledged. A pulled one waits here, since a delivery
   * given back counts as a try and would end in the dead letters unrun: once the event is
   * finished it is dropped, once it is free (given up, or the claim of a dead pod ran out) it
   * runs. A pushed one is given back at once (`RetryLater`), to come again after the longest a
   * claim lasts: its platform waits for the answer.
   * @throws {BrokerUnavailableError} When the ledger could not be asked: the message comes again,
   * since running it could run it twice.
   * @throws {BrokerEventHeldError} When the consumer stopped or lost the message during the wait,
   * or the event is still held after it.
   */
  private async _claimEvent(
    topic: string,
    group: string,
    eventId: string,
    retry: RetryPolicy,
    signals: readonly AbortSignal[],
    how: ConsumeMode,
  ): Promise<string | RetryLater> {
    const holdMs = BrokerBase.maxHandlingMsOf(retry);
    const fields = { broker: this.name, driver: this.tech, topic, group, eventId };
    let waited: { readonly signal: AbortSignal; readonly until: number } | undefined;
    for (let round = 0; ; round++) {
      const claim = await this._askLedger(fields, async (ledger) => {
        const taken = await ledger.claim(topic, group, eventId, holdMs);
        return taken ?? ((await ledger.isFinished(topic, group, eventId)) ? 'finished' : undefined);
      });
      if (claim === 'finished') {
        log.info('a message whose event was settled is dropped', fields);
        brokerMetrics.duplicate(this.name, topic);
      }
      if (claim !== undefined) {
        return claim;
      }
      const error = new BrokerEventHeldError({ connection: this.name, driver: this.tech, topic });
      if (how.isPushed) {
        log.info('a message whose event runs in another delivery is given back', {
          ...fields,
          retryDelayMs: holdMs,
        });
        return { kind: 'retry', error, retryDelayMs: holdMs };
      }
      if (waited === undefined) {
        log.info('a message whose event runs in another delivery waits for it', fields);
        waited = {
          signal: AbortSignal.any([...signals]),
          until: performance.now() + holdMs + HELD_MARGIN_MS,
        };
      }
      if (!waited.signal.aborted && performance.now() < waited.until) {
        await retryTool.wait(Math.min(HELD_POLL_MS * 2 ** round, HELD_POLL_MAX_MS), waited.signal);
      }
      if (waited.signal.aborted || performance.now() >= waited.until) {
        log.info('a message whose event runs in another delivery comes again', fields);
        throw error;
      }
    }
  }

  /** Asks the ledger; a failure is logged and fails the delivery back to the driver. */
  private async _askLedger<T>(
    fields: Readonly<Record<string, string>>,
    ask: (ledger: BrokerEventLedger) => Promise<T>,
  ): Promise<T> {
    try {
      return await ask(await this._eventLedger());
    } catch (e) {
      log.error('the event of a message could not be claimed; the message comes again', e, fields);
      throw BrokerUnavailableError.from(e, {
        connection: this.name,
        driver: this.tech,
        op: 'event-ledger',
      });
    }
  }

  /** Marks the event of a settled message finished; a failure is logged, the message stays settled. */
  private async _finishEvent(topic: string, group: string, eventId: string): Promise<void> {
    try {
      const ledger = await this._eventLedger();
      await ledger.finish(topic, group, eventId, this._eventWindowMs());
    } catch (e) {
      log.warn('the event of a settled message could not be kept; a second copy may run', e, {
        broker: this.name,
        driver: this.tech,
        topic,
        group,
        eventId,
      });
    }
  }

  /**
   * Marks the event finished in the transaction of its handler (`brokerEvent`).
   * @throws {BrokerEventHeldError} When this delivery no longer holds the event.
   * @throws {DeveloperError} `leyyo.broker.event.ledger-not-transactional`.
   */
  private async _finishJoined(
    topic: string,
    group: string,
    eventId: string,
    claim: string,
    tx: object | undefined,
  ): Promise<void> {
    const ledger = await this._eventLedger();
    if (ledger.finishInTransaction === undefined) {
      throw new DeveloperError(
        'leyyo.broker.event.ledger-not-transactional',
        `The event ledger of the broker ${this.name} cannot join a transaction`,
        {
          connection: this.name,
          driver: this.tech,
          topic,
          hint: 'The events are kept in the memory of the process or in a cache, which commit nothing together with the database of the handler.',
          fix: `Keep them in the database the handler writes to: BrokerInboxRecords.create('${this.name}').configure({ store: 'main' }).attach() of @leyyo/broker-records.`,
        },
      );
    }
    const isKept = await ledger.finishInTransaction(
      topic,
      group,
      eventId,
      claim,
      this._eventWindowMs(),
      tx,
    );
    if (!isKept) {
      throw new BrokerEventHeldError({ connection: this.name, driver: this.tech, topic });
    }
  }

  /**
   * Gives up the claim of a message that comes again, only while the event still holds it; a
   * failure leaves it to the claim's time.
   */
  private async _releaseEvent(
    topic: string,
    group: string,
    eventId: string,
    claim: string,
  ): Promise<void> {
    try {
      const ledger = await this._eventLedger();
      await ledger.release(topic, group, eventId, claim);
    } catch (e) {
      log.warn('the claim of a message that comes again could not be given up', e, {
        broker: this.name,
        driver: this.tech,
        topic,
        group,
        eventId,
      });
    }
  }

  /**
   * Runs the handler with retries, then sends the message to the dead letters; answers how it
   * ended. A message that comes, or whose next try would begin, past its deadline (`Deadline`) is
   * not run, not tried again and not sent to the dead letters: it ends as `expired`, which every
   * driver acknowledges like `ok`. A message whose `data-version` is not a positive integer goes to the dead letters
   * without a try (`BrokerDataVersionInvalidError`), like one whose data is not JSON. When the consumer
   * stops (`signal`) between two tries, it fails: not handled, it comes again. When it stops while a
   * try runs (`stopping`), that try's signal is aborted, and the message fails the same way, never
   * tried again or dead-lettered here.
   *
   * Redeliveries of the broker count (`WireMessage.deliveryCount`): every earlier delivery is one
   * try spent, so a message given back again and again (a handler that overruns its grace, a pod
   * that dies on it) goes to the dead letters once its deliveries used up `retries + 1` tries,
   * untried as `BrokerDeliveryLimitError`. Dead letters (`.dlq`) are not limited this way.
   *
   * A dead letter whose handler failed every try is never acknowledged: after the longest wait
   * between tries (`maxDelayMs`, which paces a reader that keeps failing) it is given back to the
   * driver (`KeptDeadLetter`), so the broker keeps it and gives it again; there is no further
   * place to move it (`nam.9.4`).
   *
   * With `isSingleTry` (a pushed message of `single-try`) one try runs per delivery: a failed one
   * with tries left is given back (`RetryLater`) with the wait the next try would have waited, the
   * platform's `deliveryCount` counts the tries, and a failed dead letter is given back at once.
   * A pushed message (`isPushed`) opens the broker for its dead letter, which nothing opened yet.
   */
  private async _consume<D>(
    topic: string,
    group: string,
    wire: WireMessage,
    handler: (message: BrokerMessage<D>) => Promise<void>,
    retry: RetryPolicy,
    signal: AbortSignal,
    stopping: AbortSignal,
    how: ConsumeMode,
  ): Promise<ConsumeResult | KeptDeadLetter | RetryLater> {
    const { retries } = retry;
    const isDeadLetter = topic.endsWith(DLQ);
    // Earlier deliveries of the broker, one try each; dead letters have nowhere further to go.
    const deliveries = wire.deliveryCount;
    const spent =
      isDeadLetter || deliveries === undefined || !Number.isSafeInteger(deliveries)
        ? 0
        : Math.max(0, deliveries - 1);
    let lastError: unknown;
    let decoded: ReturnType<BrokerBase['_decode']> | undefined;
    try {
      decoded = this._decode(wire);
    } catch (e) {
      lastError = e;
    }
    const version = decoded?.version;
    const dataVersion = version === undefined ? 1 : Number(version);
    const isVersionValid =
      version === undefined || (/^[1-9][0-9]*$/.test(version) && Number.isSafeInteger(dataVersion));
    // A check that could not ask gave messages back without a try: these deliveries spent none,
    // so the message still has its last one.
    const isHeldBack =
      this._setupFailedAt !== undefined &&
      performance.now() - this._setupFailedAt < 2 * BrokerBase.maxHandlingMsOf(retry);
    let attempts = Math.min(spent, isHeldBack ? retries : retries + 1);
    let message: Omit<BrokerMessage<D>, 'signal'> | undefined;
    if (isVersionValid) {
      if (decoded !== undefined) {
        message = {
          topic,
          key: wire.key,
          data: decoded.data as D,
          dataVersion,
          headers: decoded.headers,
        };
      }
      if (message !== undefined && attempts > retries) {
        // The broker gave it back as often as it may be tried: no further try runs next to a
        // stuck one or on a pod that would die on it again.
        log.warn('a message came more often than it may be tried; it goes to the dead letters', {
          broker: this.name,
          driver: this.tech,
          topic,
          group,
          deliveries,
          retries,
        });
        lastError = new BrokerDeliveryLimitError({
          connection: this.name,
          driver: this.tech,
          topic,
          deliveries: String(deliveries),
        });
        message = undefined;
      }
    } else {
      // No version a handler knows: trying it does not help, and dropping it would lose it.
      lastError = new BrokerDataVersionInvalidError({
        connection: this.name,
        driver: this.tech,
        topic,
        dataVersion: version.slice(0, 32),
      });
    }
    // A timed-out try that did not end within its grace: it still runs.
    let overrun: Promise<void> | undefined;
    // A function: the driver aborts the lease meanwhile, which the compiler does not see.
    const isLost = (): boolean => wire.leaseLost?.aborted === true;
    // A function too: the consumer stops meanwhile.
    const isStopping = (): boolean => stopping.aborted;
    // The payload check of the broker (broker-11); a dead letter and Leyyo's own topics have none.
    const check =
      isDeadLetter || topic.startsWith(LEYYO_TOPIC)
        ? undefined
        : brokerPayloadChecks.find(this.name);
    // `isFinal` when the check refused the payload for good: no further try, as for a broken type;
    // `isSetup` when it could not ask (refused credentials), which says nothing of the message.
    const refusal = { isFinal: false, isSetup: false };
    // A function: the check fails inside the try, which the compiler does not see.
    const isHeld = (): boolean => refusal.isSetup;
    const startedAt = performance.now();
    // How long a message waits here for the setup: the driver's lock still covers one try after it.
    const longestWaitMs = BrokerBase.maxHandlingMsOf(retry) - retry.timeoutMs - retry.graceMs;
    let setupWaits = 0;
    while (message !== undefined && attempts <= retries) {
      if (isLost()) {
        // Another consumer has it now: no try here (fencing), not even a first one.
        log.warn('a message lost its lease before a try; it is not handled here', {
          broker: this.name,
          driver: this.tech,
          topic,
          group,
          attempts,
        });
        throw BrokerUnavailableError.from(wire.leaseLost?.reason, {
          connection: this.name,
          driver: this.tech,
          op: 'lease',
        });
      }
      if (isStopping()) {
        // The consumer stops: no try begins, the message comes again.
        throw BrokerUnavailableError.from(stopping.reason, {
          connection: this.name,
          driver: this.tech,
          op: 'consume',
        });
      }
      attempts++;
      const current = message;
      const attempt = attempts;
      // Set in the context of the try, where the deadline of the message is read.
      const late = { isPassed: false };
      refusal.isSetup = false;
      try {
        await this._inEvent(topic, group, wire, attempt, 'process', () => {
          // The deadline of the message is the deadline of its call (`callDeadline`); a dead
          // letter is read whatever its deadline.
          if (!isDeadLetter && callDeadline.fromMessage(wire.headers) === 0) {
            // Past the time its publisher gave it: nobody waits for it, so the try never begins
            // and none follows. Its one line carries the failure of its last try, when it had one.
            late.isPassed = true;
            this._expired(topic, group, wire, attempt - 1, lastError);
            return Promise.resolve();
          }
          return this._timed(
            async (signal, cut) => {
              // What the calls of this try follow: not the stop of the consumer (`_timed`).
              callSignal.set(cut);
              let data = current.data;
              try {
                if (typeof wire.value !== 'string') {
                  data = (await this._decodeBytes(
                    topic,
                    wire.value,
                    current.dataVersion,
                    current.headers,
                  )) as D;
                } else if (check !== undefined) {
                  await check.incoming(topic, {
                    data,
                    dataVersion: current.dataVersion,
                    headers: current.headers,
                  });
                }
              } catch (e) {
                // What the check asks may be down for a while (503): only that is tried again.
                refusal.isSetup = brokerPayloadChecks.find(this.name)?.isSetupFailure?.(e) === true;
                refusal.isFinal = !refusal.isSetup && !(e instanceof ServiceUnavailableError);
                throw e;
              }
              return handler({ ...current, data, signal });
            },
            retry,
            (running) => {
              overrun = running;
            },
            wire.leaseLost,
            stopping,
          );
        });
        if (late.isPassed) {
          // Acknowledged by the driver like a handled one; never a dead letter.
          return 'expired';
        }
        return attempt === 1 && spent === 0 ? 'ok' : 'retried';
      } catch (e) {
        lastError = e;
        if (isLost()) {
          // Another consumer has it now (fencing): failed back, never tried again or dead-lettered.
          await this._lineOfTry(topic, group, wire, attempt, () => {
            log.warn(
              'a message lost its lease while its handler ran; it is not tried again here',
              e,
              {
                broker: this.name,
                driver: this.tech,
                topic,
                group,
                attempt,
              },
            );
          });
          throw e;
        }
        if (overrun !== undefined) {
          // A second try would run next to the first: the message fails back to the driver, and
          // the broker's own redelivery decides when it comes again.
          await this._lineOfTry(topic, group, wire, attempt, () => {
            log.error(
              'a timed-out handler did not end within its grace; the message is not tried again in this process',
              e,
              {
                broker: this.name,
                driver: this.tech,
                topic,
                group,
                attempt,
                timeoutMs: retry.timeoutMs,
                graceMs: retry.graceMs,
              },
            );
          });
          throw e;
        }
        if (isStopping()) {
          // The consumer stopped while the try ran: not tried again, never a dead letter here.
          await this._lineOfTry(topic, group, wire, attempt, () => {
            log.warn('a consumer stopped while its handler ran; the message comes again', e, {
              broker: this.name,
              driver: this.tech,
              topic,
              group,
              attempt,
            });
          });
          throw BrokerUnavailableError.from(e, {
            connection: this.name,
            driver: this.tech,
            op: 'consume',
          });
        }
        // Data that breaks its type does not get better by trying again.
        if (e instanceof ValidationError || refusal.isFinal) {
          break;
        }
        if (isHeld()) {
          // No try of the message was spent.
          attempts--;
          setupWaits++;
          this._setupFailedAt = performance.now();
          if (setupWaits === 1) {
            await this._lineOfTry(topic, group, wire, attempt, () => {
              log.error(
                'the payload check of a message could not ask; the message waits, never a dead letter',
                e,
                { broker: this.name, driver: this.tech, topic, group },
              );
            });
          }
        }
        if (attempts <= retries) {
          // Doubled every try, up to the longest wait: a dependency that is down gets time to come back.
          const delayMs = retryTool.delayOf(
            {
              times: Math.max(retries, setupWaits),
              delayMs: retry.delayMs,
              maxDelayMs: retry.maxDelayMs,
              jitter: 'none',
            },
            isHeld() ? setupWaits : attempts,
          );
          if (how.isSingleTry) {
            // The platform tries it again: given back with the wait, never waited for here.
            await this._lineOfTry(topic, group, wire, attempt, () => {
              log.warn('a pushed message failed its try; the platform delivers it again', e, {
                broker: this.name,
                driver: this.tech,
                topic,
                group,
                attempt,
                retryDelayMs: delayMs,
              });
            });
            return { kind: 'retry', error: e, retryDelayMs: delayMs };
          }
          await retryTool.wait(delayMs, signal);
          if (signal.aborted) {
            // The consumer stops: the message is not handled and comes again.
            await this._lineOfTry(topic, group, wire, attempt, () => {
              log.warn('a consumer stops between two tries; the message comes again', e, {
                broker: this.name,
                driver: this.tech,
                topic,
                group,
                attempt,
              });
            });
            throw BrokerUnavailableError.from(e, {
              connection: this.name,
              driver: this.tech,
              op: 'consume',
            });
          }
          if (isHeld() && performance.now() - startedAt >= longestWaitMs) {
            // Before the driver's lock ends: given back, it comes again and waits on.
            return { kind: 'kept', error: e };
          }
        }
      }
    }
    // The dead-letter step and its lines belong to the message, as its tries do: the event context
    // of its last try (its correlation id, topic, group and attempt), never the caller's of the
    // code that delivered it (a memory driver runs in the publisher's context).
    return this._inEvent(
      topic,
      group,
      wire,
      attempts,
      'settle',
      async (): Promise<ConsumeResult | KeptDeadLetter> => {
        if (isDeadLetter) {
          log.error('a dead letter could not be handled; it stays and comes again', lastError, {
            driver: this.tech,
            topic,
            attempts,
          });
          if (!how.isSingleTry) {
            // Paces a reader that keeps failing: the broker gives it again only after the wait.
            await retryTool.wait(retry.maxDelayMs, signal);
          }
          return { kind: 'kept', error: lastError };
        }
        log.error('a message goes to the dead letters', lastError, {
          driver: this.tech,
          topic,
          attempts,
        });
        const name = this.errorNameOf(lastError);
        const letter: WireMessage = {
          ...(wire.key === undefined ? {} : { key: wire.key }),
          value: wire.value,
          headers: {
            ...this._storedHeaders(wire.headers),
            'dlq-error': name,
            'dlq-attempts': String(attempts),
            'dlq-topic': topic,
            'dlq-group': group,
            'dlq-id': randomUUID(),
          },
        };
        try {
          if (how.isPushed) {
            // Nothing opened the broker for a pushed consumer, nor made its dead-letter topic.
            await this._run('dead-letter', async () => {
              await this._ensure([topic + DLQ]);
              await this.send(topic + DLQ, [letter]);
            });
          } else {
            await this.bounded('dead-letter', () => this.send(topic + DLQ, [letter]));
          }
        } catch (e) {
          log.error('a message could not go to the dead letters; it comes again', e, {
            broker: this.name,
            driver: this.tech,
            topic,
            group,
          });
          throw e;
        }
        return 'dead-letter';
      },
    );
  }

  /**
   * Writes a line of a try after its handler span ended (a retry, a stop, a lost lease) in a step
   * of the message, as its dead letter is written: the event context of the try and a `settle`
   * span under the message's trace, so the line carries the `traceId` too (broker-347).
   */
  private _lineOfTry(
    topic: string,
    group: string,
    wire: WireMessage,
    attempt: number,
    write: () => void,
  ): Promise<void> {
    return this._inEvent(topic, group, wire, attempt, 'settle', () => {
      write();
      return Promise.resolve();
    });
  }

  /**
   * Runs `work` in the event context of a message: its messaging fields (system, destination,
   * group, attempt, message id), its source, the baggage of its headers when trusted and its
   * correlation id; with a tracer, in a span `{operation} {topic}` that continues the trace the
   * message carries (`traceparent`), so the handler's span is its child and every line written
   * in it (the handler's failure, the dead letter) carries the trace (broker-329).
   */
  private _inEvent<T>(
    topic: string,
    group: string,
    wire: WireMessage,
    attempt: number,
    operation: 'process' | 'settle',
    work: () => Promise<T>,
  ): Promise<T> {
    const correlationId = correlation.fromEvent(wire.headers);
    // The broker's own setting, or `undefined` to leave it to `PROPAGATION_TRUSTED_KINDS`.
    const trusted = this.resolved().isBaggageTrusted;
    return asl.run(
      'event',
      () => {
        messaging.setAll({
          system: this.tech,
          destination: topic,
          group,
          attempt,
          ...(wire.messageId === undefined ? {} : { messageId: wire.messageId }),
        });
        callHandler.set('source', topic);
        propagation.fromInbound(wire.headers, { trusted });
        wire.writeCallFields?.();
        return this._traced(`${operation} ${topic}`, work);
      },
      correlationId === undefined ? {} : { correlationId },
    );
  }

  /**
   * Runs `work` in a span of the running context, the child of the trace read from the message's
   * headers; ended with the error `work` failed with. Without a tracer it only runs `work`.
   */
  private async _traced<T>(name: string, work: () => Promise<T>): Promise<T> {
    const span = tracing.start(name);
    if (span === undefined) {
      return work();
    }
    try {
      const result = await span.within(work);
      tracing.end(span);
      return result;
    } catch (e) {
      tracing.end(span, BaseError.cast(e));
      throw e;
    }
  }

  private _checkOptions(options: O): void {
    this._checkLimits(options);
  }

  /**
   * Checks the numbers of a consumer (`LIMITED_OPTIONS`): whole and within their limits, so a
   * message never waits for hours between its tries or is tried without end.
   */
  private _checkLimits(options: Partial<Record<keyof typeof LIMITED_OPTIONS, unknown>>): void {
    for (const [option, [least, most]] of Object.entries(LIMITED_OPTIONS)) {
      const value = options[option as keyof typeof LIMITED_OPTIONS];
      if (
        value !== undefined &&
        (typeof value !== 'number' || !Number.isSafeInteger(value) || value < least || value > most)
      ) {
        throw new DeveloperError(
          'leyyo.broker.invalid-options',
          `${option} is an integer from ${String(least)} to ${String(most)}`,
          {
            connection: this.name,
            driver: this.tech,
            option,
            value,
            hint: 'Retries are counted and their waits and the handler timeout are whole milliseconds; the limits keep a message from waiting for hours or being tried without end.',
            fix: `Give ${option} as a whole number from ${String(least)} to ${String(most)}, e.g. .configure({ retries: 3, retryDelayMs: 1000, retryMaxDelayMs: 30000, handlerTimeoutMs: 60000 }), or leave it out for the default.`,
          },
        );
      }
    }
  }

  /**
   * Runs a try of a handler with a signal of its own. A try that takes longer than `timeoutMs`
   * fails with `HandlerTimeoutError`: its signal is aborted with it, and the failure is answered
   * once the handler ended or `graceMs` passed. A handler still running then is given to
   * `onOverrun`, so the caller never starts another try next to it. A consumer that stops
   * (`stopping`) aborts the signal too, with its reason; the try is still waited for, up to its
   * timeout, so a handler that honours its signal ends the stop at once.
   *
   * `cut` is the signal of the calls the handler makes (`callSignal`): aborted with the same reason
   * at the timeout and when the lease is lost, never by a stop, so a deploy does not cut a payment
   * in flight. A lease that is gone because this broker closed its own connection after the drain
   * is the stop's too. Both signals belong to this try alone: once it ended nothing aborts them.
   */
  private async _timed(
    work: (signal: AbortSignal, cut: AbortSignal) => Promise<void>,
    retry: RetryPolicy,
    onOverrun: (running: Promise<void>) => void,
    lease?: AbortSignal,
    stopping?: AbortSignal,
  ): Promise<void> {
    const controller = new AbortController();
    const cut = new AbortController();
    const link = this._brokerLink;
    const onStop = (): void => {
      controller.abort(stopping?.reason);
    };
    if (stopping?.aborted === true) {
      onStop();
    } else {
      stopping?.addEventListener('abort', onStop, { once: true });
    }
    // A handler that throws at once fails like one that rejects.
    const running = Promise.resolve().then(() => work(controller.signal, cut.signal));
    const state = { isSettled: false };
    const settled = (): void => {
      state.isSettled = true;
    };
    running.then(settled, settled);
    // A lease the driver lost ends the wait like the timeout, with its reason (fencing).
    let onLost: (() => void) | undefined;
    const lost = new Promise<void>((resolve) => {
      if (lease === undefined) {
        return;
      }
      onLost = resolve;
      if (lease.aborted) {
        resolve();
      } else {
        lease.addEventListener('abort', onLost, { once: true });
      }
    });
    let isTimedOut: boolean;
    try {
      isTimedOut = await timeLimits.outlasts(Promise.race([running, lost]), retry.timeoutMs);
    } finally {
      if (onLost !== undefined) {
        lease?.removeEventListener('abort', onLost);
      }
      stopping?.removeEventListener('abort', onStop);
    }
    const isLost = lease?.aborted === true && !state.isSettled;
    if (!isTimedOut && !isLost) {
      // Ended in time: its result, or its failure.
      return running;
    }
    const reason: unknown = lease?.reason;
    const error = isLost
      ? reason instanceof Error
        ? reason
        : new BrokerUnavailableError({ connection: this.name, driver: this.tech, op: 'lease' })
      : new HandlerTimeoutError({ timeoutMs: retry.timeoutMs });
    controller.abort(error);
    if (!isLost || !link.isLeft) {
      cut.abort(error);
    }
    const ended = running.then(
      () => undefined,
      () => undefined,
    );
    if (await timeLimits.outlasts(ended, retry.graceMs)) {
      onOverrun(ended);
    }
    throw error;
  }

  /**
   * Checks a topic name: `<domain>.<event-name>` in kebab-case, `<topic>.dlq` only where allowed,
   * `leyyo.` topics only for Leyyo. A last segment `v2`, `v3`, ... is a version the topic may carry
   * (`nam.9.2`); any other version segment (`v0`, `v1`, a version not at the end) is warned about
   * once, not refused, so the topics in use keep working.
   * @throws {DeveloperError} `leyyo.broker.invalid-topic`.
   */
  private _checkTopic(topic: string, isDlqAllowed: boolean, isLeyyoAllowed: boolean): void {
    const isDlq = topic.endsWith(DLQ);
    const base = isDlq ? topic.slice(0, -DLQ.length) : topic;
    if (!TOPIC.test(base) || (isDlq && !isDlqAllowed)) {
      throw new DeveloperError(
        'leyyo.broker.invalid-topic',
        'A topic is <domain>.<event-name> in kebab-case; only the broker publishes to .dlq',
        {
          connection: this.name,
          driver: this.tech,
          topic,
          hint: 'Topics are <domain>.<event-name> in kebab-case; <topic>.dlq topics are made and written only by the broker.',
          fix: isDlq
            ? 'Publish to the topic itself (orders.order-created); the broker moves failed messages to orders.order-created.dlq. Subscribe to a .dlq topic to handle them.'
            : "Name the topic <domain>.<event-name> in kebab-case: 'orders.order-created', 'payments.refund-requested'.",
        },
      );
    }
    const version = this._misplacedVersionOf(base);
    if (
      version !== undefined &&
      !this._brokerVersioned.has(base) &&
      this._brokerVersioned.size < MAX_TOPICS
    ) {
      // A warning, not an error: a topic in use today keeps working (`nam.9.2`).
      this._brokerVersioned.add(base);
      log.warn('a topic name carries a version where none belongs; only a last v2, v3, ... may', {
        broker: this.name,
        driver: this.tech,
        topic: base,
        segment: version,
        hint: 'A topic may end with one version segment, v2, v3, ..., for a breaking change that consumers cannot read side by side on the old topic; the first version has none, so v0 and v1 are never written (nam.9.2). The usual way is dataVersion in the header, on the same topic.',
        fix: `Give the version as dataVersion on the same topic: publish('orders.order-created', { data, dataVersion: 2 }). Or, when consumers cannot read both versions side by side, end the topic with it: 'orders.order-created.v2'.`,
      });
    }
    if (!isLeyyoAllowed && topic.startsWith(LEYYO_TOPIC)) {
      throw new DeveloperError(
        'leyyo.broker.invalid-topic',
        "Topics starting with leyyo. are Leyyo's",
        {
          connection: this.name,
          driver: this.tech,
          topic,
          hint: 'Topics starting with leyyo. carry the hooks of Leyyo itself; an application topic there could mix with them.',
          fix: "Name the topic after your own domain: 'orders.order-created' instead of 'leyyo.orders.order-created'.",
        },
      );
    }
  }

  /**
   * The version segment of a topic that is out of place: any but a last `v2`, `v3`, ... after
   * `<domain>.<event-name>`; `undefined` when the topic has none.
   */
  private _misplacedVersionOf(topic: string): string | undefined {
    const segments = topic.split('.');
    const last = segments.length - 1;
    return segments.find(
      (segment, index) =>
        VERSION_SEGMENT.test(segment) &&
        !(index === last && index >= 2 && TOPIC_VERSION.test(segment)),
    );
  }

  /** Waits for the assignment of a new consumer (`waitsForAssignment`), at most `ASSIGN_WAIT_MS`. */
  private async _assignment(isAssigned: Promise<void> | undefined, group: string): Promise<void> {
    if (isAssigned === undefined) {
      return;
    }
    let timer: ReturnType<typeof setTimeout> | undefined;
    const isLate = await Promise.race([
      isAssigned.then(() => false),
      new Promise<boolean>((resolve) => {
        timer = setTimeout(() => {
          resolve(true);
        }, ASSIGN_WAIT_MS);
      }),
    ]);
    clearTimeout(timer);
    if (isLate) {
      log.warn('a consumer got no assignment in time; it may miss what came meanwhile', {
        broker: this.name,
        driver: this.tech,
        group,
        waitedMs: ASSIGN_WAIT_MS,
      });
    }
  }

  /**
   * The headers a dead letter keeps: those without credentials. A header whose name (in lower case)
   * the logger masks (`logger.piiKeys()` of `@leyyo/core`: `authorization`, `cookie`, `x-api-key`,
   * `token`, ... and the keys the application added) is dropped, since dead letters are kept for
   * days (forever on some brokers) and go back to the topic on a replay.
   */
  private _storedHeaders(headers: Readonly<Record<string, string>>): Record<string, string> {
    const secret = new Set(logger.piiKeys().map((i) => i.key));
    return Object.fromEntries(
      Object.entries(headers).filter(([name]) => !secret.has(name.toLowerCase())),
    );
  }

  /**
   * The headers of a dead letter moved back to its topic: without the `dlq-*` ones, but with the
   * group it failed in and its id. That group settled the event when it gave the message up, so
   * its ledger would drop it; under the id it runs once more (the letter sent twice still runs
   * once), while the groups that handled the event drop it as the copy it is to them.
   */
  private _replayHeaders(headers: Readonly<Record<string, string>>): Record<string, string> {
    const kept = Object.fromEntries(
      Object.entries(this._storedHeaders(headers)).filter(
        ([name]) =>
          !name.startsWith('dlq-') &&
          name !== REPLAY_GROUP_HEADER &&
          name !== REPLAY_ID_HEADER &&
          name !== REPLAY_ONLY_HEADER,
      ),
    );
    const group = headers['dlq-group'];
    const id = headers['dlq-id'];
    return group === undefined || id === undefined
      ? kept
      : { ...kept, [REPLAY_GROUP_HEADER]: group, [REPLAY_ID_HEADER]: id };
  }

  private _instance(): string {
    return systemInfo.instance.toLowerCase().replace(/[^a-z0-9-]/g, '-');
  }

  /**
   * Runs a call of the broker: an optional broker known to be down fails at once, the call ends
   * within `callTimeoutMs` (`bounded`, with `onLate` for what it makes later), and the result of
   * the call tells its state (`connections` of `@leyyo/core`). An error of the library becomes
   * the class of `errorClassOf`; only `BrokerUnavailableError` marks the connection down.
   */
  private async _run<T>(
    op: string,
    call: (signal: AbortSignal) => Promise<T>,
    onLate?: (value: T) => Promise<void> | void,
  ): Promise<T> {
    const connection = connections.find('broker', this.name);
    connection?.assertUp();
    try {
      // A broker left for its first use opens here; concurrent first calls share one open.
      if (connection !== undefined && !this.isConnected) {
        await connection.ensureOpen();
      }
      if (!this.isConnected) {
        throw new BrokerUnavailableError({ connection: this.name, driver: this.tech, op });
      }
      const result = await this.bounded(op, call, onLate);
      connection?.report();
      return result;
    } catch (e) {
      const error = this.mapError(e, op);
      connection?.report(error);
      throw error;
    }
  }
}
