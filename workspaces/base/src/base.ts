import {
  asl,
  BaseError,
  connections,
  correlation,
  DeveloperError,
  logger,
  messaging,
  propagation,
  sourceHookTool,
  messagingHookTool,
  messagingCommandTool,
  type MessagingReaderCommand,
  messagingPolicyTool,
  type MessagingEndpointInput,
  type MessagingPolicy,
  type MessagingTarget,
  sourceSettings,
  systemInfo,
  ValidationError,
  type HookSet,
  type SourceSettings,
} from '@leyyo/core';
import { BrokerReplayEndedError } from './errors/broker-replay-ended.error.ts';
import { BrokerUnavailableError } from './errors/broker-unavailable.error.ts';
import { brokerHooks, type BrokerHook } from './hooks.ts';
import { brokerMetrics, type ConsumeResult } from './metrics.ts';

/** The options every broker driver's options extend: how consumers retry. */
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
}

/** A consumer the hub may pause: its endpoints and how it starts again. */
interface BrokerReader {
  readonly endpoints: readonly MessagingEndpointInput[];
  readonly start: () => Promise<WireConsumer>;
  consumer: WireConsumer | undefined;
  isPaused: boolean;
}

const RETRY_OPTIONS = ['retries', 'retryDelayMs', 'retryMaxDelayMs'] as const;

/** A message to publish. */
export interface PublishInput<D = unknown> {
  /** Messages with the same key keep their order. */
  readonly key?: string;
  /** The payload; sent as JSON. */
  readonly data: D;
  /** The version of the payload's shape; 1 by default. Topics never carry a version. */
  readonly dataVersion?: number;
  /** Own headers; the names of `RESERVED_HEADERS` are written by the broker. */
  readonly headers?: Readonly<Record<string, string>>;
}

/** A received message. */
export interface BrokerMessage<D = unknown> {
  readonly topic: string;
  readonly key: string | undefined;
  readonly data: D;
  readonly dataVersion: number;
  readonly headers: Readonly<Record<string, string>>;
}

/** A consumer: the topics, what it is for, and what it does with each message. */
export interface SubscribeOptions<D = unknown> {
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
  /**
   * `subscribe` answers once the driver assigned the consumer its share (Kafka's partitions), at
   * most `ASSIGN_WAIT_MS` (30 s); a driver without assignments reads at once anyway. For a
   * consumer that must not miss what is published right after it starts, such as the answers of
   * a request: a new Kafka group reads only what comes after it joined.
   */
  readonly waitsForAssignment?: boolean;
}

/** A running consumer. */
export interface Subscription {
  /** The consumer group. */
  readonly group: string;
  /** Stops the consumer. */
  stop(): Promise<void>;
}

/** A message as the driver sends and receives it. */
export interface WireMessage {
  readonly key?: string;
  readonly value: string;
  readonly headers: Readonly<Record<string, string>>;
  /** The id the system gives a received message, if any; `messaging.messageId`. */
  readonly messageId?: string;
  /**
   * Writes the call fields only the driver has (a Kafka partition and offset) into the context of
   * a received message; the base runs it in that context, after `messaging`.
   */
  readonly writeCallFields?: () => void;
}

/** What the driver needs to run a consumer. */
export interface WireConsumerOptions {
  readonly group: string;
  readonly topics: readonly string[];
  readonly fromBeginning: boolean;
  /** One group per instance (`isBroadcast`); a driver may drop its queue when the instance goes. */
  readonly isBroadcast: boolean;
  /** Handles one message; a rejection means it was not handled and must come again. */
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
}

/** Options of `replay`. */
export interface ReplayOptions {
  /** At most this many dead letters are moved; every one by default. */
  readonly limit?: number;
  /** The replay ends when no dead letter came for this long; 5 seconds by default. */
  readonly idleMs?: number;
}

/** What a replay did. */
export interface ReplayResult {
  /** The topic the dead letters went back to. */
  readonly topic: string;
  /** How many were moved. */
  readonly moved: number;
}

/** A consumer of the driver. */
export interface WireConsumer {
  stop(): Promise<void>;
}

/** Headers the broker writes itself. */
export const RESERVED_HEADERS: readonly string[] = Object.freeze([
  correlation.eventHeader,
  'data-version',
  'content-type',
  // Drivers without a message key of their own (RabbitMQ) carry it in this header.
  'message-key',
  'dlq-error',
  'dlq-attempts',
  'dlq-topic',
]);

/** How a consumer tries a failed message again. */
interface RetryPolicy {
  readonly retries: number;
  readonly delayMs: number;
  readonly maxDelayMs: number;
}

const NAME = /^[a-z][a-z0-9]*(-[a-z0-9]+)*$/;
const SEGMENT = '[a-z0-9]+(-[a-z0-9]+)*';
const TOPIC = new RegExp(`^${SEGMENT}(\\.${SEGMENT})+$`);
const DLQ = '.dlq';
/** How long a replay waits for the next dead letter before it ends. */
const REPLAY_IDLE_MS = 5000;
/** The longest wait of `subscribe` for the assignment (`SubscribeOptions.waitsForAssignment`). */
const ASSIGN_WAIT_MS = 30_000;
/** How long a replay waits for its partitions (`assignsPartitions`) before it ends with none. */
const REPLAY_ASSIGN_MS = 60_000;
/** Topics of Leyyo itself (the hook transport); an application never names one. */
const LEYYO_TOPIC = 'leyyo.';

const log = logger.named('leyyo.broker');

const wait = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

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

  /** The name of the broker, unique among the brokers of the process. */
  readonly name: string;
  /** The driver, e.g. `kafka`. */
  readonly tech: string;
  private readonly _sourceSettings: BrokerSettings<O, C>;
  private readonly _libraryGiven: unknown;
  private _resolved: O | undefined;
  private _leyyo: BrokerBaseLeyyo<O> | undefined;
  private readonly _brokerTopics = new Set<string>();
  private readonly _brokerConsumers = new Set<WireConsumer>();
  private readonly _brokerReaders = new Set<BrokerReader>();
  private _brokerOpenedAt: number | undefined;
  private readonly _brokerWriters = new Map<string, () => void>();
  private _brokerOwnHooks: HookSet<BrokerHook> | undefined;

  /**
   * Takes the driver, the name, where the settings come from and what `.native(...)` gave. Options
   * given in code are checked here; a config when it is read.
   * @throws {DeveloperError} `leyyo.broker.invalid-name`, `leyyo.broker.invalid-options`.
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
    this._sourceSettings = settings;
    this._libraryGiven = library;
    if ('options' in settings) {
      this._checkOptions(settings.options);
    }
  }

  /**
   * The view of the broker for the packages of leyyo.
   * @internal
   */
  get $leyyo(): BrokerBaseLeyyo<O> {
    this._leyyo ??= {
      options: () => this.resolved(),
      library: this._libraryGiven,
      setHooks: (own) => {
        this._brokerOwnHooks = own;
      },
      publish: (topic, input) => this._brokerPublish(topic, [input], true),
      subscribe: (options, service, instance) =>
        this._brokerSubscribe(options, true, service, instance),
      pauseReaders: (command) => this._pauseReaders(command),
      resumeReaders: (command) => this._resumeReaders(command),
    };
    return this._leyyo;
  }

  /**
   * The options, resolved once: those given in code, or the values of the config, read after the
   * config is loaded. Drivers read them when they connect.
   * @throws {ConfigLoadError}, {DeveloperError} `leyyo.broker.wrong-config`,
   * `leyyo.broker.invalid-options`.
   */
  protected resolved(): O {
    if (this._resolved === undefined) {
      const read = sourceSettings.read(this._sourceSettings, { area: 'broker', name: this.name });
      const options = 'options' in read ? read.options : this.toOptions(read.config);
      this._checkOptions(options);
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
   * The client of the driver's library, for what Leyyo does not offer.
   * @throws {DeveloperError} `leyyo.broker.not-open` before the connection is open.
   */
  abstract get native(): N;

  /** Whether the connection is open. */
  abstract get isConnected(): boolean;

  /**
   * Opens the connection; the lifecycle calls it at bootstrap, after the config is loaded. An open
   * broker stays as it is. Once it is open, the hooks are told (`opened`): the broker's own
   * (`.hook(...)` of its setup) when it has any, else those of `brokers.hook(...)` and of every
   * data source.
   * @throws {BaseError} what the driver's `open` throws (`ConfigLoadError`, `DeveloperError`, ...).
   */
  async connect(): Promise<void> {
    if (this.isConnected) {
      return;
    }
    await this.open();
    this._brokerOpenedAt = Date.now();
    this._brokerTellOpened();
  }

  /**
   * Stops the consumers, then closes the connection; the lifecycle calls it at shutdown. The hooks
   * are told (`closed`) when it was open.
   */
  async close(): Promise<void> {
    const consumers = [...this._brokerConsumers];
    this._brokerConsumers.clear();
    this._brokerReaders.clear();
    await Promise.allSettled(consumers.map((c) => c.stop()));
    this._brokerTopics.clear();
    const openedAt = this._brokerOpenedAt;
    this._brokerOpenedAt = undefined;
    try {
      await this.disconnect();
    } finally {
      if (openedAt !== undefined) {
        sourceHookTool.closed(brokerHooks, {
          area: 'broker',
          tech: this.tech,
          name: this.name,
          openedAt,
          own: this._brokerOwnHooks,
        });
      }
    }
  }

  /**
   * The health check of the broker: whether its connection is open. It asks the server nothing,
   * so a broker that went away counts only once the driver notices.
   * @throws {BrokerUnavailableError} When the connection is not open.
   */
  ping(): Promise<void> {
    return this.isConnected
      ? Promise.resolve()
      : Promise.reject(new BrokerUnavailableError({ broker: this.name, op: 'ping' }));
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
    messagingHookTool.declared(
      brokerHooks,
      this._writerEndpoint(name, messagingPolicyTool.policyOf(topic)),
    );
  }

  /**
   * Starts a consumer of the group `<service>.<purpose>` (with the instance for a broadcast). Its
   * topics and their dead-letter topics are created when missing.
   * @throws {DeveloperError} `leyyo.broker.invalid-topic`, `leyyo.broker.invalid-purpose`.
   */
  subscribe<D>(options: SubscribeOptions<D>): Promise<Subscription> {
    return this._brokerSubscribe(options, false, undefined, undefined);
  }

  /**
   * Moves the dead letters of `<topic>.dlq` back to `<topic>`, with their key, data and headers
   * but without the `dlq-*` headers, so the consumers of the topic try them again (a message that
   * fails again goes back to the dead letters). Each one is sent before it leaves the dead letters:
   * a stop between the two sends it twice, never loses it. Ends after `limit` messages or when
   * none came for `idleMs`. Run by a person or a pipeline (`leyyo run broker.replay <topic>`),
   * once the cause of the failures is fixed; never by a service while it serves.
   * @throws {DeveloperError} `leyyo.broker.invalid-topic` for a `.dlq` topic or an invalid one,
   * `leyyo.broker.invalid-options` for a limit or wait that is not a positive integer.
   * @throws {BrokerUnavailableError} When the broker does not take them.
   */
  async replay(topic: string, options: ReplayOptions = {}): Promise<ReplayResult> {
    this._checkTopic(topic, false, true);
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
            broker: this.name,
            option,
            value,
            hint: 'A replay moves at most limit dead letters and ends when none came for idleMs milliseconds.',
            fix: `Give ${option} as a whole number of 1 or more, e.g. replay(topic, { limit: 100, idleMs: 5000 }), or leave it out.`,
          },
        );
      }
    }
    const dlq = topic + DLQ;
    const owner = systemInfo.serviceName ?? 'service';
    let moved = 0;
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
    const consumer = await this._run('replay', async () => {
      await this._ensure([topic, dlq]);
      return this.consume({
        group: `${owner}.dlq-replay`,
        topics: [dlq],
        fromBeginning: true,
        isBroadcast: false,
        isKept: true,
        // The wait for the next dead letter starts once the partitions are there.
        onAssigned: () => {
          idle();
        },
        onMessage: async (_topic, wire) => {
          if (moved >= limit) {
            // Not handled: it stays among the dead letters for the next replay.
            throw new BrokerReplayEndedError({ broker: this.name, topic });
          }
          moved++;
          idle();
          const headers = Object.fromEntries(
            Object.entries(wire.headers).filter(([name]) => !name.startsWith('dlq-')),
          );
          await this.send(topic, [
            { ...(wire.key === undefined ? {} : { key: wire.key }), value: wire.value, headers },
          ]);
          if (moved >= limit) {
            finish();
          }
        },
      });
    });
    if (this.assignsPartitions) {
      // A group joins before it reads: give the join its time, then wait idleMs from it.
      timer = setTimeout(finish, Math.max(idleMs, REPLAY_ASSIGN_MS));
    } else {
      idle();
    }
    try {
      await done;
    } finally {
      if (timer !== undefined) {
        clearTimeout(timer);
      }
      await consumer.stop();
    }
    log.info('dead letters replayed', { broker: this.name, topic, moved });
    return { topic, moved: Math.min(moved, limit) };
  }

  /** Creates topics that are missing; for setup commands and tests. */
  async ensureTopics(topics: readonly string[]): Promise<void> {
    topics.forEach((t) => {
      this._checkTopic(t, true, false);
    });
    await this._run('ensureTopics', () => this._ensure(topics));
  }

  /**
   * Whether a consumer reads only after the driver assigned it its share (Kafka's partitions,
   * told by `onAssigned`); a replay then waits for that before it counts the idle time.
   */
  protected readonly assignsPartitions: boolean = false;

  /** Opens the connection of the driver; `connect` calls it when the broker is not open. */
  protected abstract open(): Promise<void>;
  /** Sends messages to a topic that exists. */
  protected abstract send(topic: string, messages: readonly WireMessage[]): Promise<void>;
  /** Creates the topics that do not exist. */
  protected abstract createTopics(topics: readonly string[]): Promise<void>;
  /** Starts a consumer of a group. */
  protected abstract consume(options: WireConsumerOptions): Promise<WireConsumer>;
  /** Closes the connection; consumers are stopped already. */
  protected abstract disconnect(): Promise<void>;

  /**
   * Tells the hooks that the broker opened: its own when it has any, else those of
   * `brokers.hook(...)` and of every data source; `sourceHookTool` builds nothing without a hook.
   */
  private _brokerTellOpened(): void {
    let options: O;
    try {
      options = this.resolved();
    } catch (e) {
      log.warn('the opened hook of a broker could not be told', { broker: this.name, cause: e });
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
    const topic = messagingPolicyTool.nameOf(target);
    this._checkTopic(topic, false, isLeyyo);
    if (!isLeyyo) {
      messagingPolicyTool.warnUsed('broker', target, 'writer');
    }
    if (inputs.length === 0) {
      return;
    }
    const messages = inputs.map((i) => this._wire(i));
    await this._run('publish', async () => {
      await this._ensure([topic]);
      await this.send(topic, messages);
    });
    brokerMetrics.published(this.name, topic, messages.length);
    if (!isLeyyo) {
      this._writerOf(topic, messagingPolicyTool.policyOf(target))();
    }
  }

  /** The marker of the producer side of a topic, made on its first publish. */
  private _writerOf(topic: string, policy: MessagingPolicy | undefined): () => void {
    let marker = this._brokerWriters.get(topic);
    if (marker === undefined) {
      marker = messagingHookTool.observer(brokerHooks, this._writerEndpoint(topic, policy));
      this._brokerWriters.set(topic, marker);
    }
    return marker;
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
        broker: this.name,
        purpose: options.purpose,
        hint: 'The purpose is the second part of the consumer group <service>.<purpose>; group names are kebab-case segments.',
        fix: "Give a kebab-case purpose: broker.subscribe({ topics, purpose: 'invoice-generator', handler }), or @Listener({ purpose: 'invoice-generator' }).",
      });
    }
    if (service !== undefined && !NAME.test(service)) {
      throw new DeveloperError('leyyo.broker.invalid-group', 'A group service is kebab-case', {
        broker: this.name,
        service,
        hint: 'The service is the first part of the consumer group <service>.<purpose>; group names are kebab-case segments.',
        fix: "Pass a kebab-case service name, e.g. brokerHookTransport(broker, { group: 'billing-service' }), or leave it out for the service's own name.",
      });
    }
    if (instance !== undefined && !NAME.test(instance)) {
      throw new DeveloperError('leyyo.broker.invalid-instance', 'A group instance is kebab-case', {
        broker: this.name,
        instance,
        hint: 'A broadcast group is <service>.<purpose>.<instance>, one per pod; group names are kebab-case segments.',
        fix: "Pass a kebab-case instance, e.g. brokerHookTransport(broker, { instance: 'orders-7d9f-x2k' }), or leave it out to use the pod's HOSTNAME.",
      });
    }
    const owner = service ?? systemInfo.serviceName ?? 'service';
    const group = [
      owner,
      options.purpose,
      ...(options.isBroadcast === true ? [instance ?? this._instance()] : []),
    ].join('.');
    const own = this.resolved();
    const retry: RetryPolicy = {
      retries: options.retries ?? own.retries ?? 3,
      delayMs: options.retryDelayMs ?? own.retryDelayMs ?? 1000,
      maxDelayMs: options.retryMaxDelayMs ?? own.retryMaxDelayMs ?? 30_000,
    };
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
      options.waitsForAssignment === true && this.assignsPartitions
        ? new Promise<void>((resolve) => {
            assigned = resolve;
          })
        : undefined;
    const start = (): Promise<WireConsumer> =>
      this._run('subscribe', async () => {
        await this._ensure([
          ...topics,
          ...topics.filter((t) => !t.endsWith(DLQ)).map((t) => t + DLQ),
        ]);
        return this.consume({
          group,
          topics,
          fromBeginning: options.fromBeginning === true,
          isBroadcast: options.isBroadcast === true,
          onMessage: (topic, wire) => {
            readers.get(topic)?.();
            return this._handle(topic, group, wire, options.handler, retry);
          },
          onAssigned: (topic, details) => {
            assigned();
            const endpoint = endpoints.get(topic);
            if (endpoint !== undefined) {
              messagingHookTool.assigned(brokerHooks, { ...endpoint, details });
            }
          },
        });
      });
    if (isLeyyo) {
      const consumer = await start();
      this._brokerConsumers.add(consumer);
      await this._assignment(isAssigned, group);
      return {
        group,
        stop: async () => {
          this._brokerConsumers.delete(consumer);
          await consumer.stop();
        },
      };
    }
    // A reader of the application: the hub may pause it, and it starts paused when a pause holds.
    const reader: BrokerReader = {
      endpoints: [...endpoints.values()],
      start,
      consumer: undefined,
      isPaused: false,
    };
    const held = this._pauseOf(reader);
    if (held === undefined) {
      reader.consumer = await start();
      this._brokerConsumers.add(reader.consumer);
      await this._assignment(isAssigned, group);
    } else {
      reader.isPaused = true;
      this._tellPaused(reader, held, true);
    }
    this._brokerReaders.add(reader);
    return {
      group,
      stop: async () => {
        this._brokerReaders.delete(reader);
        const consumer = reader.consumer;
        reader.consumer = undefined;
        if (consumer !== undefined) {
          this._brokerConsumers.delete(consumer);
          await consumer.stop();
        }
      },
    };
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
      if (
        reader.isPaused ||
        !reader.endpoints.some((e) => messagingCommandTool.matches(command, e))
      ) {
        continue;
      }
      reader.isPaused = true;
      const consumer = reader.consumer;
      reader.consumer = undefined;
      if (consumer !== undefined) {
        this._brokerConsumers.delete(consumer);
        await consumer.stop();
      }
      this._tellPaused(reader, command, true);
    }
  }

  /** Starts again the paused consumers the command names, when no other pause holds them. */
  private async _resumeReaders(command: MessagingReaderCommand): Promise<void> {
    for (const reader of [...this._brokerReaders]) {
      if (
        !reader.isPaused ||
        !reader.endpoints.some((e) => messagingCommandTool.matches(command, e)) ||
        this._pauseOf(reader) !== undefined
      ) {
        continue;
      }
      reader.isPaused = false;
      const consumer = await reader.start();
      // Stopped meanwhile: the subscription or the broker was closed while it started.
      if (!this._brokerReaders.has(reader)) {
        await consumer.stop();
        continue;
      }
      reader.consumer = consumer;
      this._brokerConsumers.add(consumer);
      this._tellPaused(reader, command, false);
    }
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

  private async _ensure(topics: readonly string[]): Promise<void> {
    const missing = topics.filter((t) => !this._brokerTopics.has(t));
    if (missing.length > 0) {
      await this.createTopics(missing);
      missing.forEach((t) => this._brokerTopics.add(t));
    }
  }

  private _wire<D>(input: PublishInput<D>): WireMessage {
    const own = input.headers ?? {};
    for (const name of Object.keys(own)) {
      if (RESERVED_HEADERS.includes(name.toLowerCase())) {
        throw new DeveloperError('leyyo.broker.reserved-header', 'The broker writes this header', {
          broker: this.name,
          header: name,
          hint: `The broker writes ${RESERVED_HEADERS.join(', ')} itself; a header of the caller would break correlation, versions or dead letters.`,
          fix: `Remove the ${name} header from headers; give the version as dataVersion and the key as key: publish(topic, { key, data, dataVersion: 2 }).`,
        });
      }
    }
    const headers: Record<string, string> = {
      ...own,
      'content-type': 'application/json',
      'data-version': String(input.dataVersion ?? 1),
    };
    correlation.toEvent(headers);
    propagation.toHeaders(headers);
    return {
      ...(input.key === undefined ? {} : { key: input.key }),
      value: JSON.stringify(input.data),
      headers,
    };
  }

  /** Runs the handler with retries; at the end the message goes to the dead letters. */
  private async _handle<D>(
    topic: string,
    group: string,
    wire: WireMessage,
    handler: (message: BrokerMessage<D>) => Promise<void>,
    retry: RetryPolicy,
  ): Promise<void> {
    const startedAt = performance.now();
    const result = await this._consume(topic, group, wire, handler, retry);
    brokerMetrics.consumed(this.name, topic, result, (performance.now() - startedAt) / 1000);
  }

  /** Runs the handler with retries, then sends the message to the dead letters; answers how it ended. */
  private async _consume<D>(
    topic: string,
    group: string,
    wire: WireMessage,
    handler: (message: BrokerMessage<D>) => Promise<void>,
    retry: RetryPolicy,
  ): Promise<ConsumeResult> {
    const { retries } = retry;
    const correlationId = correlation.fromEvent(wire.headers);
    let lastError: unknown;
    let attempts = 0;
    let message: BrokerMessage<D> | undefined;
    try {
      message = {
        topic,
        key: wire.key,
        data: JSON.parse(wire.value) as D,
        dataVersion: Number(wire.headers['data-version'] ?? 1),
        headers: wire.headers,
      };
    } catch (e) {
      lastError = e;
    }
    while (message !== undefined && attempts <= retries) {
      attempts++;
      const current = message;
      const attempt = attempts;
      try {
        await asl.run(
          'event',
          () => {
            messaging.setAll({
              system: this.tech,
              destination: topic,
              group,
              attempt,
              ...(wire.messageId === undefined ? {} : { messageId: wire.messageId }),
            });
            propagation.fromHeaders(wire.headers);
            wire.writeCallFields?.();
            return handler(current);
          },
          correlationId === undefined ? {} : { correlationId },
        );
        return attempt === 1 ? 'ok' : 'retried';
      } catch (e) {
        lastError = e;
        // Data that breaks its type does not get better by trying again.
        if (e instanceof ValidationError) {
          break;
        }
        if (attempts <= retries) {
          // Doubled every try, up to the longest wait: a dependency that is down gets time to come back.
          await wait(Math.min(retry.delayMs * 2 ** (attempts - 1), retry.maxDelayMs));
        }
      }
    }
    if (topic.endsWith(DLQ)) {
      log.error('a dead letter could not be handled', lastError, { topic, attempts });
      return 'dropped';
    }
    log.error('a message goes to the dead letters', lastError, { topic, attempts });
    const name = lastError instanceof Error ? lastError.name : typeof lastError;
    await this.send(topic + DLQ, [
      {
        ...(wire.key === undefined ? {} : { key: wire.key }),
        value: wire.value,
        headers: {
          ...wire.headers,
          'dlq-error': name,
          'dlq-attempts': String(attempts),
          'dlq-topic': topic,
        },
      },
    ]);
    return 'dead-letter';
  }

  private _checkOptions(options: O): void {
    for (const option of RETRY_OPTIONS) {
      const value = options[option];
      if (value !== undefined && (!Number.isSafeInteger(value) || value < 0)) {
        throw new DeveloperError(
          'leyyo.broker.invalid-options',
          `${option} is a non-negative integer`,
          {
            broker: this.name,
            option,
            value,
            hint: 'Retries are counted and their waits are given in whole milliseconds, so they cannot be negative or fractional.',
            fix: `Give ${option} as a whole number of 0 or more, e.g. .configure({ retries: 3, retryDelayMs: 1000, retryMaxDelayMs: 30000 }), or leave it out for the default.`,
          },
        );
      }
    }
  }

  private _checkTopic(topic: string, isDlqAllowed: boolean, isLeyyoAllowed: boolean): void {
    const isDlq = topic.endsWith(DLQ);
    const base = isDlq ? topic.slice(0, -DLQ.length) : topic;
    if (!TOPIC.test(base) || (isDlq && !isDlqAllowed)) {
      throw new DeveloperError(
        'leyyo.broker.invalid-topic',
        'A topic is <domain>.<event-name> in kebab-case; only the broker publishes to .dlq',
        {
          broker: this.name,
          topic,
          hint: 'Topics are <domain>.<event-name> in kebab-case; <topic>.dlq topics are made and written only by the broker.',
          fix: isDlq
            ? 'Publish to the topic itself (orders.order-created); the broker moves failed messages to orders.order-created.dlq. Subscribe to a .dlq topic to handle them.'
            : "Name the topic <domain>.<event-name> in kebab-case: 'orders.order-created', 'payments.refund-requested'.",
        },
      );
    }
    if (!isLeyyoAllowed && topic.startsWith(LEYYO_TOPIC)) {
      throw new DeveloperError(
        'leyyo.broker.invalid-topic',
        "Topics starting with leyyo. are Leyyo's",
        {
          broker: this.name,
          topic,
          hint: 'Topics starting with leyyo. carry the hooks of Leyyo itself; an application topic there could mix with them.',
          fix: "Name the topic after your own domain: 'orders.order-created' instead of 'leyyo.orders.order-created'.",
        },
      );
    }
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
        group,
        waitedMs: ASSIGN_WAIT_MS,
      });
    }
  }

  private _instance(): string {
    return systemInfo.hostname.toLowerCase().replace(/[^a-z0-9-]/g, '-');
  }

  /**
   * Runs a call of the broker: an optional broker known to be down fails at once, and the result
   * of the call tells its state (`connections` of `@leyyo/core`).
   */
  private async _run<T>(op: string, call: () => Promise<T>): Promise<T> {
    const connection = connections.find('broker', this.name);
    connection?.assertUp();
    try {
      if (!this.isConnected) {
        throw new BrokerUnavailableError({ broker: this.name, op });
      }
      const result = await call();
      connection?.report();
      return result;
    } catch (e) {
      const error =
        e instanceof BaseError ? e : BrokerUnavailableError.from(e, { broker: this.name, op });
      connection?.report(error);
      throw error;
    }
  }
}
