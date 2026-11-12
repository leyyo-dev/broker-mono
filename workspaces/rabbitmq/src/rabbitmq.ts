import { randomUUID } from 'node:crypto';
import { DeveloperError, logger, systemInfo } from '@leyyo/core';
import {
  BrokerBase,
  BrokerSetup,
  BrokerUnavailableError,
  type BrokerSettings,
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
import { BrokerRabbitmqConfig, type BrokerRabbitmqOptions } from './config/rabbitmq.config.ts';

/** The connection of the rabbitmq-client library. */
export type RabbitMqClient = Connection;

/** The library's own options of `.native(...)`: TLS, timeouts, heartbeats of the connection. */
export type BrokerRabbitmqNative = ConnectionOptions;

/**
 * The setup of `BrokerRabbitmq`: `.configure(...)`, `.native(...)` with the options of the
 * connection (the `url` of the options wins), `.attach()`.
 */
export class BrokerRabbitmqSetup extends BrokerSetup<
  BrokerRabbitmq,
  BrokerRabbitmqOptions,
  BrokerRabbitmqOptions,
  BrokerRabbitmqNative
> {}

const log = logger.named('leyyo.broker.rabbitmq');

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
 * `BrokerRabbitmq.create().configure(BROKER_RABBITMQ_CONFIG).attach()` reads `BROKER_RABBITMQ_*`,
 * `.configure({ url: 'amqp://localhost' })` takes the options.
 *
 * A topic is a durable fanout exchange; a consumer group is a quorum queue bound to the exchanges of
 * its topics, so every group gets every message and the instances of a group share them. A
 * broadcast group gets an exclusive queue that goes with its connection. `<topic>.dlq` also gets a
 * queue of its own, so dead letters are kept until someone reads them. A queue receives the
 * messages published after it was bound: `fromBeginning` has nothing to replay.
 */
export class BrokerRabbitmq extends BrokerBase<RabbitMqClient, BrokerRabbitmqOptions> {
  private readonly _library: BrokerRabbitmqNative;
  private _connected: Connected | undefined;

  /** The setup of a RabbitMQ broker. */
  static create(name?: string): BrokerRabbitmqSetup {
    return new BrokerRabbitmqSetup(
      name,
      (settings, n, library) => new BrokerRabbitmq(n, settings, library),
      BrokerRabbitmqConfig,
    );
  }

  protected constructor(
    name: string,
    settings: BrokerSettings<BrokerRabbitmqOptions, BrokerRabbitmqOptions>,
    library: BrokerRabbitmqNative | undefined,
  ) {
    super('rabbitmq', name, settings, library);
    this._library = library ?? {};
  }

  /**
   * The connection.
   * @throws {DeveloperError} `leyyo.broker.not-open` before `connect`.
   */
  get native(): RabbitMqClient {
    return this._ready().client;
  }

  /** Whether the connection is open. */
  get isConnected(): boolean {
    return this._connected !== undefined;
  }

  /**
   * Opens the connection and waits until it is up, with the address of the options (the `url` of
   * `.native(...)` cannot override it).
   * @throws {ConfigLoadError} when the config of the broker is missing or wrong.
   */
  protected async open(): Promise<void> {
    if (this._connected !== undefined) {
      return;
    }
    const { url } = this.resolved();
    if (this._library.url !== undefined) {
      log.warn('url of .native(...) is overridden by the options', { broker: this.name });
    }
    const client = new Connection({
      connectionName: `${systemInfo.serviceName ?? 'leyyo'}.${this.name}`,
      ...this._library,
      url,
    });
    try {
      await client.onConnect(this._library.connectionTimeout ?? 10_000);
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
    const concurrency = this.resolved().concurrency ?? 1;
    // A replay reads the queue that keeps the dead letters of the .dlq topic.
    const queue = options.isKept === true ? (options.topics[0] ?? options.group) : options.group;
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
        'leyyo.broker.not-open',
        'The RabbitMQ connection exists once the broker is connected',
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

/** Queues of groups and dead letters are quorum queues: replicated, kept on disk. */
const QUORUM = { 'x-queue-type': 'quorum' } as const;
