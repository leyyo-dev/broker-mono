import {
  connections,
  DeveloperError,
  logger,
  systemInfo,
  transportPolicy,
  type TransportTls,
} from '@leyyo/core';
import {
  brokerPayloadChecks,
  BrokerAuthenticationError,
  BrokerBase,
  type BrokerErrorClass,
  BrokerMessageTooLargeError,
  BrokerQuotaError,
  BrokerSetup,
  BrokerTimeoutError,
  BrokerUnavailableError,
  type BrokerSettings,
  type WireConsumer,
  type WireConsumerOptions,
  wireValueTool,
  type WireDeadLetters,
  type WireMessage,
} from '@leyyo/broker';
import type { KafkaJS } from '@confluentinc/kafka-javascript';
import { BrokerKafkaConfig, type BrokerKafkaOptions } from './config/kafka.config.ts';
import { letterReader } from './letter-reader.ts';
import { PartitionReader, type ReaderPartition } from './partition-reader.ts';
import { schemaIdFrame } from './schema-id-frame.ts';

/** The client of the Confluent library, in its KafkaJS-compatible form. */
export type KafkaClient = KafkaJS.Kafka;

/** The library's own options of `.native(...)`: SASL, TLS objects, timeouts, retries of the client. */
export type BrokerKafkaNative = Partial<KafkaJS.KafkaConfig>;

/**
 * The setup of `BrokerKafka`: `.configure(...)`, `.native(...)` with the options of the client
 * (the `brokers`, `clientId` and `ssl` of the options win), `.attach()`.
 */
export class BrokerKafkaSetup extends BrokerSetup<
  BrokerKafka,
  BrokerKafkaOptions,
  BrokerKafkaOptions,
  BrokerKafkaNative
> {}

interface PreparedConsumer {
  readonly consumer: KafkaJS.Consumer;
  readonly reader: PartitionReader;
}

interface Connected {
  readonly kafka: KafkaClient;
  readonly producer: KafkaJS.Producer;
  readonly admin: KafkaJS.Admin;
}

/**
 * The library's `rebalanceTimeout`, 300 s by default; it hands librdkafka twice the value as
 * `max.poll.interval.ms`. Polling no longer waits for a message (the partition reader queues it
 * and `eachMessage` returns at once, broker-326), but a revoke does: it waits for the messages in
 * hand of the revoked partitions, with all their tries, before the partitions go, and the
 * consumer does not poll meanwhile. Past the interval the group drops the member and hands the
 * message to another (broker-352).
 */
const POLL_INTERVAL_MS = 300_000;
/**
 * The longest `rebalanceTimeout`: the library gives librdkafka twice the value, and librdkafka's
 * `max.poll.interval.ms` is at most 86 400 000 (24 h).
 */
const MAX_POLL_INTERVAL_MS = 43_200_000;
/** Time beyond the tries for the dead letter's publish and the commit. */
const POLL_MARGIN_MS = 30_000;
/**
 * The producer is idempotent (librdkafka's `enable.idempotence`): the cluster writes a send the
 * library tries again once, and keeps the order of a partition across retries, so the records of
 * an outbox arrive as they were written. librdkafka needs every in-sync replica to acknowledge
 * (`acks` -1), at most 5 requests in flight and retries above 0 (the library's 5) for it; the
 * driver sets the first two itself, so `.native(...)` cannot loosen them.
 */
const PRODUCER_SETTINGS: KafkaJS.ProducerConfig = {
  idempotent: true,
  acks: -1,
  maxInFlightRequests: 5,
};
/** librdkafka's code of a rebalance that revokes partitions (`ERR__REVOKE_PARTITIONS`). */
const REVOKE_PARTITIONS = -174;
/** librdkafka's code of a rebalance that assigns partitions (`ERR__ASSIGN_PARTITIONS`). */
const ASSIGN_PARTITIONS = -175;
/** librdkafka rejected run because this consumer is no longer in the connected state. */
const INVALID_CONSUMER_STATE = -172;
/** Partitions a consumer handles at once when neither `concurrency` nor `partitions` is given. */
const DEFAULT_CONCURRENCY = 3;

const log = logger.named('leyyo.broker.BrokerKafka');

/**
 * librdkafka's codes of a message over the size the client or the cluster takes:
 * `ERR_MSG_SIZE_TOO_LARGE` (10), `ERR_INVALID_MSG_SIZE` (4).
 */
const TOO_LARGE_CODES = new Set([10, 4]);
/**
 * librdkafka's codes of a limit: the producer's queue is full (`ERR__QUEUE_FULL`, -184), a quota
 * of the cluster (`ERR_THROTTLING_QUOTA_EXCEEDED`, 89).
 */
const QUOTA_CODES = new Set([-184, 89]);
/**
 * librdkafka's codes of a call that ran out of time: a message not delivered in time
 * (`ERR__MSG_TIMED_OUT`, -192), a local timeout (`ERR__TIMED_OUT`, -185), a request
 * (`ERR_REQUEST_TIMED_OUT`, 7).
 */
const TIMEOUT_CODES = new Set([-192, -185, 7]);
/**
 * librdkafka's codes of refused credentials or grants: `ERR__AUTHENTICATION` (-169), the topic,
 * group, cluster, transactional id or delegation token not authorized (29, 30, 31, 53, 65),
 * `ERR_SASL_AUTHENTICATION_FAILED` (58).
 */
const AUTH_CODES = new Set([-169, 29, 30, 31, 53, 58, 65]);
/** The names of the library's own timeout errors. */
const TIMEOUT_NAMES = new Set(['KafkaJSTimeout', 'KafkaJSRequestTimeoutError']);

/**
 * A broker on Kafka through the official Confluent client:
 * `BrokerKafka.create().configure(BROKER_KAFKA_CONFIG).attach()` reads `BROKER_KAFKA_*`,
 * `.configure({ brokers: ['localhost:9092'] })` takes the options. Topics are created by the broker
 * when missing, so automatic topic creation of the cluster can stay off. The producer is
 * idempotent; a consumer handles up to `concurrency` partitions at once, each in its order.
 */
export class BrokerKafka extends BrokerBase<KafkaClient, BrokerKafkaOptions> {
  /** The prefix of the CloudEvents binding of this protocol. */
  protected override readonly cloudEventsPrefix = 'ce_';

  private readonly _library: BrokerKafkaNative;
  private _connected: Connected | undefined;
  /** Whether the open client has no broker of the cluster it can reach. */
  private _isAway = false;
  /** The look at the cluster after an error of the library, one at a time. */
  private _looking: Promise<void> | undefined;
  /** Aborted by `disconnect`: ends the waits of that look. */
  private _closing = new AbortController();

  /** The setup of a Kafka broker. */
  static create(name?: string): BrokerKafkaSetup {
    return new BrokerKafkaSetup(
      name,
      (settings, n, library) => new BrokerKafka(n, settings, library),
      BrokerKafkaConfig,
    );
  }

  protected constructor(
    name: string,
    settings: BrokerSettings<BrokerKafkaOptions, BrokerKafkaOptions>,
    library: BrokerKafkaNative | undefined,
  ) {
    super('kafka', name, settings, library);
    this._library = library ?? {};
    // Options given in code are checked at attach; a config section when it is read.
    if ('options' in settings) {
      this._checkTransport(settings.options);
    }
  }

  /**
   * The options of the config, checked by the transport policy when they are read.
   * @throws {DeveloperError} `leyyo.core.transport.refused`, `leyyo.core.transport.no-reason`.
   */
  protected override toOptions(values: BrokerKafkaOptions): BrokerKafkaOptions {
    this._checkTransport(values);
    return values;
  }

  /**
   * The client.
   * @throws {DeveloperError} `leyyo.broker.not-open` before `connect`.
   */
  get native(): KafkaClient {
    return this._ready().kafka;
  }

  /** Whether the producer and the admin client are connected. */
  get isConnected(): boolean {
    return this._connected !== undefined;
  }

  /**
   * Connects the producer and the admin client. The brokers, the client id and TLS of the options
   * win over those of `.native(...)`.
   * @throws {ConfigLoadError} when the config of the broker is missing or wrong;
   * {DeveloperError} `leyyo.broker.kafka.missing-brokers` for an empty list of brokers.
   */
  protected async open(): Promise<void> {
    if (this._connected !== undefined) {
      return;
    }
    const { brokers, clientId, ssl } = this.resolved();
    if (brokers.length === 0) {
      throw new DeveloperError('leyyo.broker.kafka.missing-brokers', 'Give at least one broker', {
        connection: this.name,
        driver: this.tech,
        hint: 'The Kafka client needs at least one bootstrap broker address to find the cluster.',
        fix: `Set BROKER_KAFKA_BROKERS=h1:9092;h2:9092 (BROKER_KAFKA_<NAME>_BROKERS for "${this.name}"), or .configure({ brokers: ['localhost:9092'] }).`,
      });
    }
    const own = { brokers, clientId, ...(ssl === undefined ? {} : { ssl }) };
    this.warnOverridden(own, this._library);
    // Loaded on the first open: an application whose broker never opens never loads librdkafka.
    const { default: confluent } = await import('@confluentinc/kafka-javascript');
    const kafka = new confluent.KafkaJS.Kafka({
      kafkaJS: {
        logLevel: confluent.KafkaJS.logLevel.NOTHING,
        ...this._library,
        clientId: clientId ?? this._library.clientId ?? systemInfo.serviceName ?? 'leyyo',
        brokers: [...brokers],
        ...this._sslOf(brokers, ssl),
      },
    });
    const producer = kafka.producer({
      kafkaJS: { ...PRODUCER_SETTINGS, logger: this._producerLogger() },
    });
    const admin = kafka.admin();
    try {
      await producer.connect();
      await admin.connect();
    } catch (e) {
      // A half-open client (the producer up, the admin refused) is closed: every probe of an
      // optional broker opens again, and each would leave a producer of librdkafka behind.
      await Promise.allSettled([producer.disconnect(), admin.disconnect()]);
      throw e;
    }
    this._connected = { kafka, producer, admin };
    this._isAway = false;
    this._closing = new AbortController();
  }

  /**
   * The logger of the producer: the only place the library tells a lost broker, as an error line
   * without its code. Each one makes the driver look whether the cluster answers. The lines go to
   * the `logger` of `.native(...)`, or to the log of Leyyo with a `logLevel` of `.native(...)`.
   */
  private _producerLogger(): KafkaJS.Logger {
    const own = this._library.logger;
    const isLogged = own === undefined && this._library.logLevel !== undefined;
    const line = (level: 'info' | 'warn' | 'error' | 'debug', message: string, extra?: object) => {
      if (own !== undefined) {
        own[level](message, extra);
      } else if (isLogged) {
        log[level](`the Kafka client: ${message}`, { broker: this.name });
      }
    };
    const bridge: KafkaJS.Logger = {
      info: (message, extra) => {
        line('info', message, extra);
      },
      warn: (message, extra) => {
        line('warn', message, extra);
      },
      error: (message, extra) => {
        line('error', message, extra);
        this._look();
      },
      debug: (message, extra) => {
        line('debug', message, extra);
      },
      namespace: () => bridge,
      setLogLevel: (level) => {
        own?.setLogLevel(level);
      },
    };
    return bridge;
  }

  /**
   * Asks the cluster after an error of the library, which also tells a single broker lost or an
   * idle connection closed: only a cluster that does not answer marks the broker down. It is asked
   * again, with a growing wait, until it answers.
   */
  private _look(): void {
    const connected = this._connected;
    if (connected === undefined || this._looking !== undefined) {
      return;
    }
    const { signal } = this._closing;
    const isCurrent = (): boolean => this._connected === connected;
    this._looking = (async () => {
      for (let failures = 1; isCurrent(); failures++) {
        try {
          await connected.admin.listTopics();
        } catch (e) {
          if (!isCurrent()) {
            return;
          }
          if (this.errorClassOf(e) === BrokerAuthenticationError) {
            // A refusal is an answer: the cluster is reached.
            this._markBack();
            return;
          }
          this._isAway = true;
          connections.find('broker', this.name)?.report(
            BrokerUnavailableError.from(e, {
              connection: this.name,
              driver: this.tech,
              op: 'connection',
            }),
          );
          await this.wait(this.retryDelayOf(failures), signal);
          continue;
        }
        if (isCurrent()) {
          this._markBack();
        }
        return;
      }
    })().finally(() => {
      this._looking = undefined;
    });
  }

  /** The cluster answered: the broker is up again when it was marked down. */
  private _markBack(): void {
    if (this._isAway) {
      this._isAway = false;
      connections.find('broker', this.name)?.report();
    }
  }

  /**
   * The `ssl` of the client: the one of the options; when missing, `true` when a broker is off
   * loopback, else the `ssl` of `.native(...)` (plain text without one). The library takes `ssl`
   * as a boolean only, and librdkafka verifies the certificate with it.
   */
  private _sslOf(
    brokers: readonly string[],
    ssl: boolean | undefined,
  ): Pick<BrokerKafkaNative, 'ssl'> {
    if (ssl !== undefined) {
      return { ssl };
    }
    if (brokers.some((b) => !transportPolicy.isLoopback(b))) {
      return { ssl: true };
    }
    const own = this._library.ssl;
    return own === undefined ? {} : { ssl: own };
  }

  /**
   * Reports every bootstrap broker to the transport policy of `@leyyo/core` (common-1660): off
   * loopback the connection goes with TLS and the certificate verified (SASL sends its
   * credentials over it), unless it has an exception (`insecure`). The brokers the cluster
   * announces later are reached with the same `ssl`, but their addresses are not checked.
   * @throws {DeveloperError} `leyyo.core.transport.refused`, `leyyo.core.transport.no-reason`.
   */
  private _checkTransport(options: BrokerKafkaOptions): void {
    const { ssl } = this._sslOf(options.brokers, options.ssl);
    // The kafkaJS block takes no TLS object, so the check of the certificate cannot be turned
    // off there: `ssl: true` is always verified.
    const tls: TransportTls = ssl === true ? 'verified' : 'none';
    for (const broker of options.brokers) {
      transportPolicy.check({
        kind: 'kafka',
        name: this.name,
        address: broker,
        tls,
        hasCredentials: this._library.sasl !== undefined,
        insecure: options.insecure,
        setting: 'BROKER_KAFKA_SSL, or BROKER_KAFKA_INSECURE_REASON',
      });
    }
  }

  protected async disconnect(): Promise<void> {
    const connected = this._connected;
    this._connected = undefined;
    this._closing.abort();
    if (connected !== undefined) {
      await Promise.allSettled([connected.producer.disconnect(), connected.admin.disconnect()]);
    }
  }

  /** The library carries bytes: a value in a binary format goes as it is (broker-11). */
  override readonly canCarryBytes: boolean = true;

  protected async send(topic: string, messages: readonly WireMessage[]): Promise<void> {
    const isFramed = this.resolved().shouldFrameSchemaId === true;
    await this._ready().producer.send({
      topic,
      messages: messages.map((m) => {
        // The id of the schema in front of the value, for Confluent's deserializers.
        const sent = isFramed ? schemaIdFrame.write(m) : m;
        return {
          ...(m.key === undefined ? {} : { key: m.key }),
          value: typeof sent.value === 'string' ? sent.value : wireValueTool.write(sent.value),
          headers: { ...sent.headers },
        };
      }),
    });
  }

  /**
   * The health check's question: the names of the topics, a metadata request to the cluster.
   */
  protected override async pingServer(): Promise<void> {
    await this._ready().admin.listTopics();
  }

  /**
   * A message too large is `BrokerMessageTooLargeError`, a full producer queue or a quota of the
   * cluster `BrokerQuotaError`, a timed-out request or delivery `BrokerTimeoutError`
   * (`BrokerUnavailableError` while no broker of the cluster can be reached), refused
   * credentials or a grant missing on a topic, a group or the cluster `BrokerAuthenticationError`,
   * by librdkafka's code. The rest is `BrokerUnavailableError`.
   */
  protected override errorClassOf(e: unknown): BrokerErrorClass | undefined {
    if (typeof e !== 'object' || e === null) {
      return undefined;
    }
    const { code, name } = e as { readonly code?: unknown; readonly name?: unknown };
    if (typeof code === 'number') {
      if (TOO_LARGE_CODES.has(code)) {
        return BrokerMessageTooLargeError;
      }
      if (QUOTA_CODES.has(code)) {
        return BrokerQuotaError;
      }
      if (TIMEOUT_CODES.has(code)) {
        return this._isAway ? BrokerUnavailableError : BrokerTimeoutError;
      }
      if (AUTH_CODES.has(code)) {
        return BrokerAuthenticationError;
      }
    }
    return typeof name === 'string' && TIMEOUT_NAMES.has(name) ? BrokerTimeoutError : undefined;
  }

  /**
   * A log shows its messages to a reader of its own; nothing can be taken out of it, so a letter is
   * never selected. The committed offsets of the replay's group tell what it moved already.
   */
  protected override readonly deadLetters: WireDeadLetters = {
    read: async (topic, group, cursor, limit) => {
      const { kafka, admin } = this._ready();
      if (!(await admin.listTopics()).includes(topic)) {
        // Nothing failed on the topic yet.
        return { letters: [] };
      }
      const [partitions, committed] = await Promise.all([
        admin.fetchTopicOffsets(topic),
        this._committedOf({ group, topics: [topic] }),
      ]);
      const asked = cursor === undefined ? undefined : letterReader.parse(cursor);
      return letterReader.read({
        kafka,
        admin,
        topic,
        group,
        limit,
        spans: new Map(
          partitions.map((p) => {
            const moved = committed.get(`${topic}:${String(p.partition)}`) ?? -1;
            // Never before what the log still keeps.
            const from = Math.max(Number(p.low), moved, asked?.get(p.partition) ?? 0);
            return [p.partition, { from, end: Number(p.high) }];
          }),
        ),
        headerTextOf: (v) => BrokerKafka.headerTextOf(v),
      });
    },
  };

  protected async createTopics(topics: readonly string[]): Promise<void> {
    const { admin } = this._ready();
    const existing = new Set(await admin.listTopics());
    const missing = topics.filter((t) => !existing.has(t));
    if (missing.length === 0) {
      return;
    }
    try {
      await admin.createTopics({
        topics: missing.map((topic) => ({ topic, numPartitions: this.resolved().partitions ?? 3 })),
      });
    } catch (e) {
      // Another instance may have created it meanwhile.
      if (!(e instanceof Error) || !/already exists/i.test(e.message)) {
        throw e;
      }
    }
  }

  /** A consumer reads once its partitions are assigned (`onAssigned`). */
  protected override readonly canAssignPartitions: boolean = true;

  /**
   * A message is handled in the process with all its tries, and a revoke waits for it, so the
   * poll interval must outlast them (broker-352); beyond what librdkafka allows the consumer
   * would be dropped from its group at every rebalance that finds a message in hand.
   * @throws {DeveloperError} `leyyo.broker.kafka.handling-too-long`.
   */
  protected override checkHandling(maxHandlingMs: number, group: string): void {
    if (maxHandlingMs + POLL_MARGIN_MS > MAX_POLL_INTERVAL_MS) {
      throw new DeveloperError(
        'leyyo.broker.kafka.handling-too-long',
        `The tries of one message of ${group} may take ${String(maxHandlingMs)} ms, longer than Kafka lets a rebalance wait for a consumer`,
        {
          connection: this.name,
          driver: this.tech,
          group,
          maxHandlingMs,
          limitMs: MAX_POLL_INTERVAL_MS - POLL_MARGIN_MS,
          hint: 'Retries run in the process, and a rebalance that revokes the partition waits for the message in hand with all its tries; a member that does not poll within max.poll.interval.ms meanwhile (at most 24 h in librdkafka, half of it as the consumer setting) is dropped from its group and the message is handled again by another.',
          fix: 'Lower retries or handlerTimeoutMs so that (retries + 1) x (handlerTimeoutMs + handlerGraceMs) plus the waits stays under 12 h, e.g. .configure({ retries: 3, handlerTimeoutMs: 60000 }) or subscribe({ ..., retries: 5, handlerTimeoutMs: 600000 }).',
        },
      );
    }
  }

  protected async consume(options: WireConsumerOptions): Promise<WireConsumer> {
    let current: PreparedConsumer | undefined = await this._prepareConsumer(options);
    const outcome = options.activationOutcome;
    const stopping = new AbortController();
    const signal = stopping.signal;
    let running = false;
    const close = async (): Promise<void> => {
      if (current !== undefined) {
        try {
          await current.reader.stop();
        } finally {
          await current.consumer.disconnect();
        }
        current = undefined;
      }
    };
    if (outcome === undefined) {
      try {
        await this._startReading(current.consumer, current.reader);
        running = true;
      } catch (error) {
        await close().catch((cleanup: unknown) => {
          log.warn('a consumer that could not start did not close', cleanup, {
            group: options.group,
          });
        });
        throw error;
      }
    }
    const start = async (): Promise<void> => {
      if (outcome === undefined || !(await this.whenActivated(outcome, signal))) {
        return;
      }
      const isStopped = (): boolean => signal.aborted;
      for (let failures = 0; !isStopped(); failures++) {
        try {
          current ??= await this._prepareConsumer(options, signal);
          if (!isStopped()) {
            await this._startReading(current.consumer, current.reader);
            running = !isStopped();
          }
          return;
        } catch (error) {
          running = false;
          if (isStopped()) {
            return;
          }
          if (!this._canRetryStart(error)) {
            log.error('the prepared consumer did not start', error, { group: options.group });
            await close();
            return;
          }
          log.warn('the prepared consumer did not start; replacing it', error, {
            group: options.group,
          });
          // Never join the group again while the old native consumer might still be active.
          await close();
          await this.wait(this.retryDelayOf(failures + 1), signal);
        }
      }
    };
    const starting = start().catch((error: unknown) => {
      log.error('the Kafka consumer could not recover', error, { group: options.group });
    });
    return {
      lag: () => this._lagOf(options),
      isRunning: () => running,
      stop: async () => {
        running = false;
        stopping.abort();
        await starting;
        await close();
      },
    };
  }

  private _canRetryStart(error: unknown): boolean {
    if (
      error instanceof DeveloperError ||
      this.mapError(error, 'consume') instanceof BrokerAuthenticationError
    ) {
      return false;
    }
    if (typeof error !== 'object' || error === null) {
      return false;
    }
    // ERR__STATE requires a fresh native consumer. The SDK classifies other temporary failures.
    const { code, retriable } = error as { readonly code?: unknown; readonly retriable?: unknown };
    return code === INVALID_CONSUMER_STATE || retriable === true;
  }

  private async _prepareConsumer(
    options: WireConsumerOptions,
    signal?: AbortSignal,
  ): Promise<PreparedConsumer> {
    signal?.throwIfAborted();
    const pollIntervalMs = this._pollIntervalOf(options);
    // A consumer that reads only after the start (`activationOutcome`) would join its group then,
    // and a group without committed offsets would begin at the end of that moment: what was
    // published while the service already answered calls (a request of the start's last step)
    // would be skipped. The ends are taken now, before the service answers, and the first
    // assignment begins there for a partition that has still no committed offset.
    const starts =
      options.activationOutcome !== undefined && !options.fromBeginning
        ? await this._uncommittedEnds(options).catch((e: unknown) => {
            log.warn(
              'the end offsets could not be read; a new group starts where Kafka puts it',
              e,
              {
                broker: this.name,
                group: options.group,
              },
            );
            return undefined;
          })
        : undefined;
    // Set once the consumer runs; a rebalance before it has no messages in hand.
    let reader: PartitionReader | undefined;
    const consumer = this._ready().kafka.consumer({
      kafkaJS: {
        groupId: options.group,
        fromBeginning: options.fromBeginning,
        // The reader commits what it handled; the library would commit a message once queued.
        autoCommit: false,
        // Without it the library keeps its own 300 s.
        ...(pollIntervalMs === undefined ? {} : { rebalanceTimeout: pollIntervalMs }),
      },
      // After every rebalance the partitions of this instance go to the hooks (endpoint-assigned);
      // a revoke waits for the messages in hand of the revoked partitions and commits them first;
      // of partitions already lost it stops their handlers.
      // Returning nothing keeps the library's own assignment.
      rebalance_cb: async (
        err: { readonly code?: unknown } | undefined,
        assignment: readonly ReaderPartition[] | undefined,
        fns?: { readonly assignmentLost: () => boolean },
      ) => {
        setTimeout(() => {
          // An error escaping the timer would end the process; the assignment is only reported.
          try {
            this._tellAssigned(consumer, options);
          } catch (e) {
            log.warn('the partitions of a consumer could not be told', e, {
              broker: this.name,
              group: options.group,
            });
          }
        }, 0);
        if (err?.code === REVOKE_PARTITIONS) {
          await reader?.revoke(
            assignment ?? [],
            fns?.assignmentLost() === true
              ? new BrokerUnavailableError({
                  connection: this.name,
                  driver: this.tech,
                  op: 'partition',
                })
              : undefined,
          );
        }
        if (err?.code === ASSIGN_PARTITIONS && starts !== undefined && starts.size > 0) {
          return this._assignFrom(options, assignment ?? [], starts);
        }
        return undefined;
      },
    });
    try {
      await consumer.connect();
      signal?.throwIfAborted();
      await consumer.subscribe({ topics: [...options.topics] });
      signal?.throwIfAborted();
      reader = new PartitionReader(
        consumer,
        options,
        this._concurrencyOf(),
        (v) => BrokerKafka.headerTextOf(v),
        this.resolved().shouldFrameSchemaId === true,
        () => brokerPayloadChecks.find(this.name)?.binary !== undefined,
      );
      return { consumer, reader };
    } catch (e) {
      // A consumer that cannot start is closed, so a failed subscribe (tried again on every probe
      // of an optional broker) leaves no client of librdkafka behind (threads, sockets).
      try {
        await consumer.disconnect();
      } catch (cleanup) {
        log.warn('a consumer that could not start did not close', cleanup, {
          broker: this.name,
          group: options.group,
        });
        throw BrokerUnavailableError.from(cleanup, {
          connection: this.name,
          driver: this.tech,
          op: 'consumer-cleanup',
        });
      }
      throw e;
    }
  }

  /**
   * The end offset of every partition of the consumer's topics that its group never committed,
   * by `topic:partition`; empty when every partition has a committed offset.
   */
  private async _uncommittedEnds(options: WireConsumerOptions): Promise<Map<string, number>> {
    const { admin } = this._ready();
    const [committed, ends] = await Promise.all([
      this._committedOf(options),
      Promise.all(
        options.topics.map(async (topic) => ({
          topic,
          partitions: await admin.fetchTopicOffsets(topic),
        })),
      ),
    ]);
    const starts = new Map<string, number>();
    for (const { topic, partitions } of ends) {
      for (const p of partitions) {
        const key = `${topic}:${String(p.partition)}`;
        if ((committed.get(key) ?? -1) < 0) {
          starts.set(key, Number(p.high));
        }
      }
    }
    return starts;
  }

  /** The committed offset of every partition of the consumer's group, by `topic:partition`. */
  private async _committedOf(
    options: Pick<WireConsumerOptions, 'group' | 'topics'>,
  ): Promise<Map<string, number>> {
    const offsets = await this._ready().admin.fetchOffsets({
      groupId: options.group,
      topics: [...options.topics],
    });
    const done = new Map<string, number>();
    for (const t of offsets) {
      for (const p of t.partitions) {
        done.set(`${t.topic}:${String(p.partition)}`, Number(p.offset));
      }
    }
    return done;
  }

  /**
   * The assignment with the ends taken at prepare as the start of each partition that has still
   * no committed offset (one another member committed meanwhile keeps its own); `undefined` keeps
   * the library's assignment. The ends are used once: a later assignment reads what was committed.
   */
  private async _assignFrom(
    options: WireConsumerOptions,
    assignment: readonly ReaderPartition[],
    starts: Map<string, number>,
  ): Promise<(ReaderPartition & { readonly offset?: number })[] | undefined> {
    const pending = assignment.filter((a) => starts.has(`${a.topic}:${String(a.partition)}`));
    if (pending.length === 0) {
      return undefined;
    }
    let committed: Map<string, number>;
    try {
      committed = await this._committedOf(options);
    } catch (e) {
      log.warn('the committed offsets could not be read; the assignment starts as it is', e, {
        broker: this.name,
        group: options.group,
      });
      starts.clear();
      return undefined;
    }
    const result = assignment.map((a) => {
      const key = `${a.topic}:${String(a.partition)}`;
      const start = starts.get(key);
      starts.delete(key);
      return start !== undefined && (committed.get(key) ?? -1) < 0
        ? { topic: a.topic, partition: a.partition, offset: start }
        : { topic: a.topic, partition: a.partition };
    });
    return result;
  }

  /**
   * The messages of a consumer's topics after its group's committed offsets: one question for the
   * group's offsets and one per topic for its end offsets, on the admin client. A partition the
   * group never committed counts from its start for a group that reads from the beginning, else
   * as nothing behind. Offsets are committed every few seconds, so the lag trails a little.
   */
  private async _lagOf(options: WireConsumerOptions): Promise<number> {
    const { admin } = this._ready();
    const [committed, ends] = await Promise.all([
      admin.fetchOffsets({ groupId: options.group, topics: [...options.topics] }),
      Promise.all(
        options.topics.map(async (topic) => ({
          topic,
          partitions: await admin.fetchTopicOffsets(topic),
        })),
      ),
    ]);
    const done = new Map<string, number>();
    for (const t of committed) {
      for (const p of t.partitions) {
        done.set(`${t.topic}:${String(p.partition)}`, Number(p.offset));
      }
    }
    let lag = 0;
    for (const { topic, partitions } of ends) {
      for (const p of partitions) {
        const end = Number(p.high);
        const at = done.get(`${topic}:${String(p.partition)}`) ?? -1;
        const from = at >= 0 ? at : options.fromBeginning ? Number(p.low) : end;
        lag += Math.max(0, end - from);
      }
    }
    return lag;
  }

  /**
   * Runs a consumer: the library reads with one worker and hands every message to the reader at
   * once, which handles up to `concurrency` partitions at once, each in its order, and commits
   * what it handled (`PartitionReader`). A message given back is read again from its offset.
   *
   * Kafka counts no deliveries: a message the base gives back is read again from its offset, so
   * the reader counts them itself, per partition (`deliveryCount`): only the offset in hand can
   * come again there. The count lives in the process; a rebalance or a restart begins it again.
   */
  private async _startReading(
    consumer: Pick<KafkaJS.Consumer, 'run'>,
    reader: PartitionReader,
  ): Promise<void> {
    await consumer.run({
      partitionsConsumedConcurrently: 1,
      eachMessage: ({ topic, partition, message }) => {
        reader.take(topic, partition, message);
        return Promise.resolve();
      },
    });
  }

  /**
   * Partitions a consumer handles at once: `concurrency`, else `partitions`, else 3; at least 1.
   * Only the partitions assigned have messages, which bounds it again.
   */
  private _concurrencyOf(): number {
    const { concurrency, partitions } = this.resolved();
    return Math.max(1, Math.floor(concurrency ?? partitions ?? DEFAULT_CONCURRENCY));
  }

  /**
   * The poll interval a consumer needs when the tries of one message may outlast the library's
   * 300 s; `undefined` keeps the library's.
   */
  private _pollIntervalOf(options: WireConsumerOptions): number | undefined {
    if (options.maxHandlingMs === undefined) {
      return undefined;
    }
    const needed = options.maxHandlingMs + POLL_MARGIN_MS;
    if (needed <= POLL_INTERVAL_MS) {
      return undefined;
    }
    log.warn('the poll interval is raised to outlast the tries of one message', {
      broker: this.name,
      group: options.group,
      pollIntervalMs: needed,
      hint: 'A rebalance waits as long for a member that is busy with a message.',
    });
    return needed;
  }

  /** Tells the partitions of every topic of a consumer, after a rebalance. */
  private _tellAssigned(
    consumer: { assignment(): { topic: string; partitions?: number[]; partition?: number }[] },
    options: WireConsumerOptions,
  ): void {
    if (options.onAssigned === undefined) {
      return;
    }
    let assignment: { topic: string; partitions?: number[]; partition?: number }[];
    try {
      assignment = consumer.assignment();
    } catch {
      // A consumer that is disconnecting has no assignment to tell.
      return;
    }
    for (const topic of options.topics) {
      const partitions = assignment
        .filter((a) => a.topic === topic)
        .flatMap((a) => a.partitions ?? (a.partition === undefined ? [] : [a.partition]))
        .sort((a, b) => a - b);
      options.onAssigned(topic, { partitions });
    }
  }

  private _ready(): Connected {
    return this.requireOpen(this._connected, 'Kafka client');
  }
}
