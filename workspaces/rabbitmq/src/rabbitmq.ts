import { randomUUID } from 'node:crypto';
import { config, DeveloperError, systemInfo } from '@leyyo/core';
import {
  Broker,
  BrokerSetup,
  BrokerUnavailableError,
  type BrokerSetupOptions,
  type WireConsumer,
  type WireConsumerOptions,
  type WireMessage,
} from '@leyyo/broker';
import {
  Connection,
  ConsumerStatus,
  type ConnectionOptions,
  type Publisher,
} from 'rabbitmq-client';
import { RabbitMqConfig } from './config/rabbitmq.config.ts';

/** The connection of the rabbitmq-client library. */
export type RabbitMqClient = Connection;

/** The options of `.rabbitmq(...)`: the connection's options and how consumers work. */
export interface RabbitMqOptions extends ConnectionOptions {
  /**
   * Messages a consumer handles at once; 1 by default, which keeps the order of a queue. More is
   * faster, but messages of one key may then be handled out of order.
   */
  readonly concurrency?: number;
}

/** Options a RabbitMQ setup collects, by setup method. */
export interface RabbitMqSetupOptions extends BrokerSetupOptions {
  readonly rabbitmq?: RabbitMqOptions;
}

/** The setup of `RabbitMqBroker`: `.rabbitmq(...)`, `.broker(...)`, `.attach()`. */
export class RabbitMqSetup extends BrokerSetup<RabbitMqBroker, RabbitMqSetupOptions> {
  /** The connection's options (url, timeouts, tls) and the concurrency of consumers. */
  rabbitmq(options: RabbitMqOptions): this {
    return this.set('rabbitmq', options);
  }
}

interface Connected {
  readonly client: RabbitMqClient;
  readonly publisher: Publisher;
}

const DLQ = '.dlq';
const KEY_HEADER = 'message-key';

/** The text of a header value of the client. */
function headerText(value: unknown): string | undefined {
  if (typeof value === 'string') {
    return value;
  }
  if (typeof value === 'number' || typeof value === 'boolean') {
    return String(value);
  }
  return Buffer.isBuffer(value) ? value.toString('utf8') : undefined;
}

/**
 * A broker on RabbitMQ through rabbitmq-client, which reconnects on its own:
 * `RabbitMqBroker.create('main').rabbitmq({ url: 'amqp://localhost' }).attach()`. Without a url in
 * code it reads `RABBITMQ_URL` when it connects.
 *
 * A topic is a durable fanout exchange; a consumer group is a quorum queue bound to the exchanges of
 * its topics, so every group gets every message and the instances of a group share them. A
 * broadcast group gets an exclusive queue that goes with its connection. `<topic>.dlq` also gets a
 * queue of its own, so dead letters are kept until someone reads them. A queue receives the
 * messages published after it was bound: `fromBeginning` has nothing to replay.
 */
export class RabbitMqBroker extends Broker<RabbitMqClient> {
  private readonly _options: RabbitMqOptions;
  private _connected: Connected | undefined;

  /** The setup of a RabbitMQ broker. */
  static create(name?: string): RabbitMqSetup {
    return new RabbitMqSetup(name, (o, n) => new RabbitMqBroker(n, o));
  }

  protected constructor(name: string | undefined, options: Readonly<RabbitMqSetupOptions>) {
    super('rabbitmq', name, options.broker);
    this._options = options.rabbitmq ?? {};
  }

  /**
   * The connection.
   * @throws {DeveloperError} `leyyo.broker.rabbitmq.not-connected` before `connect`.
   */
  get native(): RabbitMqClient {
    return this._ready().client;
  }

  /** Whether the connection is open. */
  get isConnected(): boolean {
    return this._connected !== undefined;
  }

  /**
   * Opens the connection and waits until it is up.
   * @throws {DeveloperError} `leyyo.broker.rabbitmq.missing-url` when neither the code nor
   * `RABBITMQ_URL` gives an address.
   */
  async connect(): Promise<void> {
    if (this._connected !== undefined) {
      return;
    }
    // `concurrency` is for consumers, not an option of the connection.
    const connection: ConnectionOptions = { ...this._options };
    Reflect.deleteProperty(connection, 'concurrency');
    const url = connection.url ?? config.get(RabbitMqConfig).url;
    if (url === undefined || url === '') {
      throw new DeveloperError(
        'leyyo.broker.rabbitmq.missing-url',
        'Give the RabbitMQ address in .rabbitmq({ url }) or RABBITMQ_URL',
        { broker: this.name },
      );
    }
    const client = new Connection({
      connectionName: `${systemInfo.serviceName ?? 'leyyo'}.${this.name}`,
      ...connection,
      url,
    });
    try {
      await client.onConnect(connection.connectionTimeout ?? 10_000);
    } catch (e) {
      await client.close();
      throw e;
    }
    this._connected = { client, publisher: client.createPublisher({ confirm: true }) };
  }

  protected async disconnect(): Promise<void> {
    const connected = this._connected;
    this._connected = undefined;
    if (connected !== undefined) {
      await connected.publisher.close().catch(() => undefined);
      await connected.client.close();
    }
  }

  protected async send(topic: string, messages: readonly WireMessage[]): Promise<void> {
    const { publisher } = this._ready();
    for (const m of messages) {
      await publisher.send(
        {
          exchange: topic,
          routingKey: '',
          durable: true,
          messageId: randomUUID(),
          contentType: m.headers['content-type'] ?? 'application/json',
          headers: { ...m.headers, ...(m.key === undefined ? {} : { [KEY_HEADER]: m.key }) },
        },
        Buffer.from(m.value, 'utf8'),
      );
    }
  }

  protected async createTopics(topics: readonly string[]): Promise<void> {
    const { client } = this._ready();
    for (const topic of topics) {
      await client.exchangeDeclare({ exchange: topic, type: 'fanout', durable: true });
      if (topic.endsWith(DLQ)) {
        // Without a queue, a fanout exchange drops what it gets; the dead letters wait in this one.
        await client.queueDeclare({ queue: topic, durable: true, arguments: QUORUM });
        await client.queueBind({ queue: topic, exchange: topic });
      }
    }
  }

  protected consume(options: WireConsumerOptions): Promise<WireConsumer> {
    const { client } = this._ready();
    const concurrency = this._options.concurrency ?? 1;
    const queue = options.group;
    const consumer = client.createConsumer(
      {
        queue,
        queueOptions: options.isBroadcast
          ? { exclusive: true, durable: false }
          : { durable: true, arguments: QUORUM },
        queueBindings: options.topics.map((exchange) => ({ queue, exchange })),
        qos: { prefetchCount: concurrency },
        concurrency,
        // A message the base could not handle (nor move to its dead letters) comes again.
        requeue: true,
      },
      async (message) => {
        const headers: Record<string, string> = {};
        let key: string | undefined;
        for (const [name, value] of Object.entries(message.headers ?? {})) {
          const text = headerText(value);
          if (text === undefined) {
            continue;
          }
          if (name === KEY_HEADER) {
            key = text;
          } else {
            headers[name] = text;
          }
        }
        await options.onMessage(message.exchange, {
          ...(key === undefined ? {} : { key }),
          value: message.rawBody.toString('utf8'),
          headers,
          ...(message.messageId === undefined ? {} : { messageId: message.messageId }),
        });
        return ConsumerStatus.ACK;
      },
    );
    return new Promise((resolve, reject) => {
      const onError = (e: unknown): void => {
        consumer.off('ready', onReady);
        reject(BrokerUnavailableError.from(e, { broker: this.name, op: 'subscribe' }));
      };
      const onReady = (): void => {
        consumer.off('error', onError);
        resolve({
          stop: async () => {
            await consumer.close();
          },
        });
      };
      consumer.once('ready', onReady);
      consumer.once('error', onError);
    });
  }

  private _ready(): Connected {
    if (this._connected === undefined) {
      throw new DeveloperError(
        'leyyo.broker.rabbitmq.not-connected',
        'The RabbitMQ connection exists once the broker is connected',
        { broker: this.name },
      );
    }
    return this._connected;
  }
}

/** Queues of groups and dead letters are quorum queues: replicated, kept on disk. */
const QUORUM = { 'x-queue-type': 'quorum' } as const;
