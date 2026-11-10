import { DeveloperError, logger, systemInfo } from '@leyyo/core';
import {
  BrokerBase,
  BrokerSetup,
  type BrokerSettings,
  type WireConsumer,
  type WireConsumerOptions,
  type WireMessage,
} from '@leyyo/broker';
import confluent from '@confluentinc/kafka-javascript';
import type { KafkaJS } from '@confluentinc/kafka-javascript';
import { BrokerKafkaConfig, type BrokerKafkaOptions } from './config/kafka.config.ts';
import { kafkaCall } from './kafka-call.ctx.ts';

/** The client of the Confluent library, in its KafkaJS-compatible form. */
export type KafkaClient = KafkaJS.Kafka;

/** The library's own options of `.native(...)`: SASL, TLS objects, timeouts, retries of the client. */
export type BrokerKafkaNative = Partial<KafkaJS.KafkaConfig>;

/** How long the lag of the endpoint stats waits for the committed offsets. */
const LAG_TIMEOUT_MS = 5000;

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

const log = logger.named('leyyo.broker.kafka');

interface Connected {
  readonly kafka: KafkaClient;
  readonly producer: KafkaJS.Producer;
  readonly admin: KafkaJS.Admin;
}

/** The text of a header value of the client. */
function headerText(value: unknown): string | undefined {
  if (typeof value === 'string') {
    return value;
  }
  if (Buffer.isBuffer(value)) {
    return value.toString('utf8');
  }
  return Array.isArray(value) ? headerText(value[0]) : undefined;
}

/**
 * A broker on Kafka through the official Confluent client:
 * `BrokerKafka.create().configure(BROKER_KAFKA_CONFIG).attach()` reads `BROKER_KAFKA_*`,
 * `.configure({ brokers: ['localhost:9092'] })` takes the options. Topics are created by the broker
 * when missing, so automatic topic creation of the cluster can stay off.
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
    for (const key of ['brokers', 'clientId', 'ssl'] as const) {
      if (own[key] !== undefined && this._library[key] !== undefined) {
        log.warn(`${key} of .native(...) is overridden by the options`, { broker: this.name });
      }
    }
    const kafka = new confluent.KafkaJS.Kafka({
      kafkaJS: {
        logLevel: confluent.KafkaJS.logLevel.NOTHING,
        ...this._library,
        clientId: clientId ?? this._library.clientId ?? systemInfo.serviceName ?? 'leyyo',
        brokers: [...brokers],
        ...(ssl === undefined ? {} : { ssl }),
      },
    });
    const producer = kafka.producer();
    const admin = kafka.admin();
    await producer.connect();
    await admin.connect();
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

  protected async consume(options: WireConsumerOptions): Promise<WireConsumer> {
    const consumer = this._ready().kafka.consumer({
      kafkaJS: { groupId: options.group, fromBeginning: options.fromBeginning },
      // After every rebalance the partitions of this instance go to the hooks (endpoint-assigned);
      // returning nothing keeps the library's own assignment.
      rebalance_cb: () => {
        setTimeout(() => {
          this._tellAssigned(consumer, options);
        }, 0);
      },
    });
    await consumer.connect();
    await consumer.subscribe({ topics: [...options.topics] });
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const headers: Record<string, string> = {};
        for (const [k, v] of Object.entries(message.headers ?? {})) {
          const text = headerText(v);
          if (text !== undefined) {
            headers[k] = text;
          }
        }
        await options.onMessage(topic, {
          ...(message.key === null ? {} : { key: message.key.toString() }),
          value: message.value?.toString() ?? 'null',
          headers,
          writeCallFields: () => {
            kafkaCall.setAll({ partition, offset: message.offset });
          },
        });
      },
    });
    return {
      stop: async () => {
        await consumer.disconnect();
      },
      lag: (topic) => this._lagOf(consumer, topic),
    };
  }

  /**
   * The messages of a topic waiting for a consumer: over the partitions of this pod, the high
   * watermark less the committed offset (the low one when the group has not committed yet).
   */
  private async _lagOf(
    consumer: {
      assignment(): { topic: string; partitions?: number[]; partition?: number }[];
      committed(
        partitions: { topic: string; partition: number }[],
        timeout?: number,
      ): Promise<{ partition: number; offset: string }[]>;
    },
    topic: string,
  ): Promise<number | undefined> {
    const partitions = this._partitionsOf(consumer.assignment(), topic);
    if (partitions.length === 0) {
      return undefined;
    }
    const [offsets, committed] = await Promise.all([
      this._ready().admin.fetchTopicOffsets(topic),
      consumer.committed(
        partitions.map((partition) => ({ topic, partition })),
        LAG_TIMEOUT_MS,
      ),
    ]);
    const done = new Map(committed.map((c) => [c.partition, Number(c.offset)]));
    let lag = 0;
    for (const partition of partitions) {
      const offset = offsets.find((o) => o.partition === partition);
      if (offset !== undefined) {
        const at = done.get(partition);
        const from = at === undefined || at < 0 ? Number(offset.low) : at;
        lag += Math.max(0, Number(offset.high) - from);
      }
    }
    return lag;
  }

  /** The partitions of a topic in an assignment, in order. */
  private _partitionsOf(
    assignment: { topic: string; partitions?: number[]; partition?: number }[],
    topic: string,
  ): number[] {
    return assignment
      .filter((a) => a.topic === topic)
      .flatMap((a) => a.partitions ?? (a.partition === undefined ? [] : [a.partition]))
      .sort((a, b) => a - b);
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
      options.onAssigned(topic, { partitions: this._partitionsOf(assignment, topic) });
    }
  }

  private _ready(): Connected {
    if (this._connected === undefined) {
      throw new DeveloperError(
        'leyyo.broker.not-open',
        'The Kafka client exists once the broker is connected',
        {
          broker: this.name,
          hint: 'The client of the library is made when the broker connects; BrokerHost connects every broker at bootstrap.',
          fix: 'Read .native after bootstrap, e.g. in a handler or a method called later, or await broker.connect() before it.',
        },
      );
    }
    return this._connected;
  }
}
