import { DeveloperError, logger, systemInfo } from '@leyyo/core';
import {
  BrokerAuthenticationError,
  BrokerBase,
  type BrokerErrorClass,
  BrokerMessageTooLargeError,
  BrokerQuotaError,
  BrokerSetup,
  BrokerTimeoutError,
  type BrokerSettings,
  type WireConsumer,
  type WireConsumerOptions,
  type WireMessage,
} from '@leyyo/broker';
import type { KafkaJS } from '@confluentinc/kafka-javascript';
import { BrokerKafkaConfig, type BrokerKafkaOptions } from './config/kafka.config.ts';
import { kafkaCall } from './kafka-call.ctx.ts';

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

interface Connected {
  readonly kafka: KafkaClient;
  readonly producer: KafkaJS.Producer;
  readonly admin: KafkaJS.Admin;
}

/**
 * The time the library gives one message between two polls: its `rebalanceTimeout`, 300 s by
 * default. It hands librdkafka twice the value as `max.poll.interval.ms`, so a last message in
 * hand may still finish; past that the group drops the member and hands the message to another.
 * Retries run in the process, so one message may hold its partition for all its tries.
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
  private readonly _library: BrokerKafkaNative;
  private _connected: Connected | undefined;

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
        broker: this.name,
        hint: 'The Kafka client needs at least one bootstrap broker address to find the cluster.',
        fix: `Set BROKER_KAFKA_BROKERS=h1:9092;h2:9092 (BROKER_KAFKA_<NAME>_BROKERS for "${this.name}"), or .configure({ brokers: ['localhost:9092'] }).`,
      });
    }
    const own = { brokers, clientId, ssl };
    this.warnOverridden(own, this._library);
    // Loaded on the first open: an application whose broker never opens never loads librdkafka.
    const { default: confluent } = await import('@confluentinc/kafka-javascript');
    const kafka = new confluent.KafkaJS.Kafka({
      kafkaJS: {
        logLevel: confluent.KafkaJS.logLevel.NOTHING,
        ...this._library,
        clientId: clientId ?? this._library.clientId ?? systemInfo.serviceName ?? 'leyyo',
        brokers: [...brokers],
        ...(ssl === undefined ? {} : { ssl }),
      },
    });
    const producer = kafka.producer({ kafkaJS: { ...PRODUCER_SETTINGS } });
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
  }

  protected async disconnect(): Promise<void> {
    const connected = this._connected;
    this._connected = undefined;
    if (connected !== undefined) {
      await Promise.allSettled([connected.producer.disconnect(), connected.admin.disconnect()]);
    }
  }

  protected async send(topic: string, messages: readonly WireMessage[]): Promise<void> {
    await this._ready().producer.send({
      topic,
      messages: messages.map((m) => ({
        ...(m.key === undefined ? {} : { key: m.key }),
        value: m.value,
        headers: { ...m.headers },
      })),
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
   * cluster `BrokerQuotaError`, a timed-out request or delivery `BrokerTimeoutError`, refused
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
        return BrokerTimeoutError;
      }
      if (AUTH_CODES.has(code)) {
        return BrokerAuthenticationError;
      }
    }
    return typeof name === 'string' && TIMEOUT_NAMES.has(name) ? BrokerTimeoutError : undefined;
  }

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
   * A message is handled in the process with all its tries, so the poll interval must outlast
   * them; beyond what librdkafka allows the consumer would be dropped from its group every time.
   * @throws {DeveloperError} `leyyo.broker.kafka.handling-too-long`.
   */
  protected override checkHandling(maxHandlingMs: number, group: string): void {
    if (maxHandlingMs + POLL_MARGIN_MS > MAX_POLL_INTERVAL_MS) {
      throw new DeveloperError(
        'leyyo.broker.kafka.handling-too-long',
        `The tries of one message of ${group} may take ${String(maxHandlingMs)} ms, longer than Kafka lets a consumer go without polling`,
        {
          broker: this.name,
          group,
          maxHandlingMs,
          limitMs: MAX_POLL_INTERVAL_MS - POLL_MARGIN_MS,
          hint: 'Retries run in the process and hold the partition; a member that does not poll within max.poll.interval.ms (at most 24 h in librdkafka, half of it as the consumer setting) is dropped from its group and the message is handled again by another.',
          fix: 'Lower retries or handlerTimeoutMs so that (retries + 1) x (handlerTimeoutMs + handlerGraceMs) plus the waits stays under 12 h, e.g. .configure({ retries: 3, handlerTimeoutMs: 60000 }) or subscribe({ ..., retries: 5, handlerTimeoutMs: 600000 }).',
        },
      );
    }
  }

  protected async consume(options: WireConsumerOptions): Promise<WireConsumer> {
    const pollIntervalMs = this._pollIntervalOf(options);
    const consumer = this._ready().kafka.consumer({
      kafkaJS: {
        groupId: options.group,
        fromBeginning: options.fromBeginning,
        // Without it the library keeps its own 300 s.
        ...(pollIntervalMs === undefined ? {} : { rebalanceTimeout: pollIntervalMs }),
      },
      // After every rebalance the partitions of this instance go to the hooks (endpoint-assigned);
      // returning nothing keeps the library's own assignment.
      rebalance_cb: () => {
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
      },
    });
    try {
      await consumer.connect();
      await consumer.subscribe({ topics: [...options.topics] });
      await this._startReading(consumer, options, this._concurrencyOf());
    } catch (e) {
      // A consumer that cannot start is closed, so a failed subscribe (tried again on every probe
      // of an optional broker) leaves no client of librdkafka behind (threads, sockets).
      await consumer.disconnect().catch((again: unknown) => {
        log.warn('a consumer that could not start did not close', again, {
          broker: this.name,
          group: options.group,
        });
      });
      throw e;
    }
    return {
      lag: () => this._lagOf(options),
      stop: async () => {
        await consumer.disconnect();
      },
    };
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
   * Runs a consumer: hands every message to the base, up to `concurrency` partitions at once.
   * The library gives a partition to one of its workers at a time, so the messages of a partition
   * are handled one after the other, in their order; a retry holds its own partition only. The
   * library's own commit does the rest: `eachMessage` returns only once the base answered, so the
   * library stores the offset after the message is handled and commits the stored offsets every
   * few seconds, on a revoke and on the close; a message given back (a throw) is sought again by
   * the library, so nothing after it in its partition is committed first. A revoke and a stop wait
   * for the messages in hand (the library runs them out before it gives up the partitions).
   *
   * Kafka counts no deliveries: a message the base gives back is read again from its offset, so
   * the driver counts them itself, per partition (`deliveryCount`): only the offset in hand can
   * come again there. The count lives in the process; a rebalance or a restart begins it again.
   */
  private async _startReading(
    consumer: Pick<KafkaJS.Consumer, 'run'>,
    options: WireConsumerOptions,
    concurrency: number,
  ): Promise<void> {
    // The offset given back last on each partition (`topic:partition`), and its deliveries. One
    // worker holds a partition at a time, so the workers never share an entry.
    const givenBack = new Map<string, { readonly offset: string; readonly count: number }>();
    await consumer.run({
      partitionsConsumedConcurrently: concurrency,
      eachMessage: async ({ topic, partition, message }) => {
        const slot = `${topic}:${String(partition)}`;
        const last = givenBack.get(slot);
        const deliveryCount = last?.offset === message.offset ? last.count + 1 : 1;
        const headers: Record<string, string> = {};
        for (const [k, v] of Object.entries(message.headers ?? {})) {
          const text = BrokerKafka.headerTextOf(v);
          if (text !== undefined) {
            headers[k] = text;
          }
        }
        try {
          await options.onMessage(topic, {
            ...(message.key === null ? {} : { key: message.key.toString() }),
            value: message.value?.toString() ?? 'null',
            headers,
            deliveryCount,
            writeCallFields: () => {
              kafkaCall.setAll({ partition, offset: message.offset });
            },
          });
        } catch (e) {
          givenBack.set(slot, { offset: message.offset, count: deliveryCount });
          throw e;
        }
        givenBack.delete(slot);
      },
    });
  }

  /**
   * Partitions a consumer handles at once: `concurrency`, else `partitions`, else 3; at least 1.
   * The library runs no more workers than the partitions assigned, which bounds it again.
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
