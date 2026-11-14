import { randomUUID } from 'node:crypto';
import { connections, logger, systemInfo } from '@leyyo/core';
import {
  BROKER_DLQ_SUFFIX,
  BROKER_KEY_HEADER,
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
   * Opens the connection and waits until it is up, at most the `connectionTimeout` of
   * `.native(...)` (10 s by default), with the address of the options (the `url` of
   * `.native(...)` cannot override it).
   * @throws {ConfigLoadError} when the config of the broker is missing or wrong;
   * {BrokerUnavailableError} when the server does not answer in time.
   */
  protected async open(): Promise<void> {
    if (this._connected !== undefined) {
      return;
    }
    const { url } = this.resolved();
    this.warnOverridden({ url }, this._library);
    const client = new Connection({
      connectionName: `${systemInfo.serviceName ?? 'leyyo'}.${this.name}`,
      ...this._library,
      url,
    });
    // Without a listener, an 'error' event of the client (a lost connection, a restart of the
    // server) would end the process; the client reconnects on its own.
    client.on('error', (e: unknown) => {
      log.error('the RabbitMQ connection failed; it reconnects', e, { broker: this.name });
      connections
        .find('broker', this.name)
        ?.report(BrokerUnavailableError.from(e, { broker: this.name, op: 'connection' }));
    });
    client.on('connection', () => {
      connections.find('broker', this.name)?.report();
    });
    const timeoutMs = this._connectTimeoutMs();
    try {
      // The client is closed here, not by the library: its close after its own timeout can leave
      // a second close waiting forever for a socket that already went.
      await client.onConnect(timeoutMs, true);
    } catch (e) {
      // Never awaited: closing a client that never connected may not end.
      client.close().catch(() => undefined);
      throw BrokerUnavailableError.from(e, { broker: this.name, op: 'connect' });
    }
    this._connected = { client, publisher: client.createPublisher({ confirm: true }) };
  }

  protected async disconnect(): Promise<void> {
    const connected = this._connected;
    this._connected = undefined;
    if (connected !== undefined) {
      await connected.publisher.close().catch(() => undefined);
      // A close may wait forever for a socket that already went: give it the connect timeout.
      let timer: ReturnType<typeof setTimeout> | undefined;
      await Promise.race([
        connected.client.close().catch(() => undefined),
        new Promise<void>((resolve) => {
          timer = setTimeout(resolve, this._connectTimeoutMs());
        }),
      ]);
      clearTimeout(timer);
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
          headers: { ...m.headers, ...(m.key === undefined ? {} : { [BROKER_KEY_HEADER]: m.key }) },
        },
        Buffer.from(m.value, 'utf8'),
      );
    }
  }

  protected async createTopics(topics: readonly string[]): Promise<void> {
    const { client } = this._ready();
    for (const topic of topics) {
      await client.exchangeDeclare({ exchange: topic, type: 'fanout', durable: true });
      if (topic.endsWith(BROKER_DLQ_SUFFIX)) {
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
          const text = BrokerRabbitmq.headerTextOf(value);
          if (text === undefined) {
            continue;
          }
          if (name === BROKER_KEY_HEADER) {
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
    // Kept for the consumer's life: a failed handler, ack or channel setup and a cancel by the
    // server are emitted as 'error', which would end the process without a listener. The client
    // sets the consumer up again on its own.
    consumer.on('error', (e: unknown) => {
      log.error('a RabbitMQ consumer failed', e, { broker: this.name, group: options.group });
    });
    return new Promise((resolve, reject) => {
      const onError = (e: unknown): void => {
        consumer.off('ready', onReady);
        // The caller gets no consumer to stop, so this one stops trying.
        consumer.close().catch(() => undefined);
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

  /**
   * The health check: whether the connection is open and the client is connected now, so a
   * connection lost while the client reconnects counts as down.
   * @throws {BrokerUnavailableError} When it is not.
   */
  override ping(): Promise<void> {
    return this._connected?.client.ready === true
      ? Promise.resolve()
      : Promise.reject(new BrokerUnavailableError({ broker: this.name, op: 'ping' }));
  }

  /** The connect timeout of `.native(...)`, 10 s by default; always positive, as 0 would never end. */
  private _connectTimeoutMs(): number {
    const given = this._library.connectionTimeout;
    return given !== undefined && given > 0 ? given : 10_000;
  }

  private _ready(): Connected {
    return this.requireOpen(this._connected, 'RabbitMQ connection');
  }
}

/** Queues of groups and dead letters are quorum queues: replicated, kept on disk. */
const QUORUM = { 'x-queue-type': 'quorum' } as const;
