import { config, DeveloperError, systemInfo } from '@leyyo/core';
import {
  Broker,
  BrokerSetup,
  type BrokerSetupOptions,
  type WireConsumer,
  type WireConsumerOptions,
  type WireMessage,
} from '@leyyo/broker';
import confluent from '@confluentinc/kafka-javascript';
import type { KafkaJS } from '@confluentinc/kafka-javascript';
import { KafkaConfig } from './config/kafka.config.ts';
import { kafkaCall } from './kafka-call.ctx.ts';

/** The client of the Confluent library, in its KafkaJS-compatible form. */
export type KafkaClient = KafkaJS.Kafka;

/** The options of `.kafka(...)`: the client's options and how new topics are made. */
export interface KafkaOptions extends Partial<KafkaJS.KafkaConfig> {
  /** Partitions of a topic the broker creates; 3 by default. */
  readonly partitions?: number;
}

/** Options a Kafka setup collects, by setup method. */
export interface KafkaSetupOptions extends BrokerSetupOptions {
  readonly kafka?: KafkaOptions;
}

/** The setup of `KafkaBroker`: `.kafka(...)`, `.broker(...)`, `.attach()`. */
export class KafkaSetup extends BrokerSetup<KafkaBroker, KafkaSetupOptions> {
  /** The client's options (brokers, ssl, sasl, timeouts) and the partitions of new topics. */
  kafka(options: KafkaOptions): this {
    return this.set('kafka', options);
  }
}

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
 * `KafkaBroker.create('main').kafka({ brokers: ['localhost:9092'] }).attach()`. Without brokers in
 * code it reads `KAFKA_BROKERS` when it connects. Topics are created by the broker when missing, so
 * automatic topic creation of the cluster can stay off.
 */
export class KafkaBroker extends Broker<KafkaClient> {
  private readonly _options: KafkaOptions;
  private _connected: Connected | undefined;

  /** The setup of a Kafka broker. */
  static create(name?: string): KafkaSetup {
    return new KafkaSetup(name, (o, n) => new KafkaBroker(n, o));
  }

  protected constructor(name: string | undefined, options: Readonly<KafkaSetupOptions>) {
    super('kafka', name, options.broker);
    this._options = options.kafka ?? {};
  }

  /**
   * The client.
   * @throws {DeveloperError} `leyyo.broker.kafka.not-connected` before `connect`.
   */
  get native(): KafkaClient {
    return this._ready().kafka;
  }

  /** Whether the producer and the admin client are connected. */
  get isConnected(): boolean {
    return this._connected !== undefined;
  }

  /**
   * Connects the producer and the admin client.
   * @throws {DeveloperError} `leyyo.broker.kafka.missing-brokers` when neither the code nor
   * `KAFKA_BROKERS` gives brokers.
   */
  async connect(): Promise<void> {
    if (this._connected !== undefined) {
      return;
    }
    // `partitions` is for new topics, not an option of the client.
    const client: Partial<KafkaJS.KafkaConfig> = { ...this._options };
    Reflect.deleteProperty(client, 'partitions');
    const brokers = client.brokers ?? config.get(KafkaConfig).brokers;
    if (brokers === undefined || brokers.length === 0) {
      throw new DeveloperError(
        'leyyo.broker.kafka.missing-brokers',
        'Give the Kafka brokers in .kafka({ brokers }) or KAFKA_BROKERS',
        { broker: this.name },
      );
    }
    const kafka = new confluent.KafkaJS.Kafka({
      kafkaJS: {
        clientId: systemInfo.serviceName ?? 'leyyo',
        logLevel: confluent.KafkaJS.logLevel.NOTHING,
        ...client,
        brokers,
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
        topics: missing.map((topic) => ({ topic, numPartitions: this._options.partitions ?? 3 })),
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
    };
  }

  private _ready(): Connected {
    if (this._connected === undefined) {
      throw new DeveloperError(
        'leyyo.broker.kafka.not-connected',
        'The Kafka client exists once the broker is connected',
        { broker: this.name },
      );
    }
    return this._connected;
  }
}
