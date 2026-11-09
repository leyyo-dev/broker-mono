import { randomUUID } from 'node:crypto';
import { DeveloperError, logger, systemInfo } from '@leyyo/core';
import {
  BrokerBase,
  BrokerSetup,
  type BrokerSettings,
  type WireConsumer,
  type WireConsumerOptions,
  type WireMessage,
} from '@leyyo/broker';
import {
  connect as connectNats,
  headers as natsHeaders,
  nanos,
  type NatsConnection,
  type NodeConnectionOptions,
} from '@nats-io/transport-node';
import {
  AckPolicy,
  DeliverPolicy,
  jetstream,
  jetstreamManager,
  type ConsumerConfig,
  type JetStreamClient,
  type JetStreamManager,
  type JsMsg,
} from '@nats-io/jetstream';
import { BrokerNatsConfig, type BrokerNatsOptions } from './config/nats.config.ts';
import { natsCall } from './nats-call.ctx.ts';

/** The connection of the nats.js client. */
export type NatsClient = NatsConnection;

/** The library's own options of `.native(...)`: TLS, credentials files, timeouts, reconnects. */
export type BrokerNatsNative = NodeConnectionOptions;

/**
 * The setup of `BrokerNats`: `.configure(...)`, `.native(...)` with the options of the connection
 * (the servers and the credentials of the options win), `.attach()`.
 */
export class BrokerNatsSetup extends BrokerSetup<
  BrokerNats,
  BrokerNatsOptions,
  BrokerNatsOptions,
  BrokerNatsNative
> {}

interface Connected {
  readonly client: NatsClient;
  readonly js: JetStreamClient;
  readonly jsm: JetStreamManager;
}

/** The loop of a consumer on one stream. */
interface StreamLoop {
  readonly stop: () => Promise<void>;
}

const KEY_HEADER = 'message-key';
const ID_HEADER = 'Nats-Msg-Id';
/** Broadcast consumers of an instance that is gone are removed by the server after this. */
const BROADCAST_INACTIVE_MS = 5 * 60_000;

const log = logger.named('leyyo.broker.nats');

/**
 * A broker on NATS JetStream through the official nats.js client:
 * `BrokerNats.create().configure(BROKER_NATS_CONFIG).attach()` reads `BROKER_NATS_*`,
 * `.configure({ servers: ['localhost:4222'] })` takes the options.
 *
 * A topic is the subject of a stream of its own (the topic with `_` for its dots, kept on disk); a
 * consumer group is a durable pull consumer of that stream, so every group gets every message and
 * the instances of a group share them. A broadcast group gets a consumer of its own that the server
 * removes when its instance is gone. `<topic>.dlq` is a stream too, so dead letters are kept.
 */
export class BrokerNats extends BrokerBase<NatsClient, BrokerNatsOptions> {
  private readonly _library: BrokerNatsNative;
  private _connected: Connected | undefined;

  /** The setup of a NATS broker. */
  static create(name?: string): BrokerNatsSetup {
    return new BrokerNatsSetup(
      name,
      (settings, n, library) => new BrokerNats(n, settings, library),
      BrokerNatsConfig,
    );
  }

  protected constructor(
    name: string,
    settings: BrokerSettings<BrokerNatsOptions, BrokerNatsOptions>,
    library: BrokerNatsNative | undefined,
  ) {
    super('nats', name, settings, library);
    this._library = library ?? {};
  }

  /** The stream of a topic: its name with `_` for the dots, which stream names cannot have. */
  static streamOf(topic: string): string {
    return topic.replaceAll('.', '_');
  }

  /**
   * The connection.
   * @throws {DeveloperError} `leyyo.broker.not-open` before `connect`.
   */
  get native(): NatsClient {
    return this._ready().client;
  }

  /** Whether the connection is open. */
  get isConnected(): boolean {
    return this._connected !== undefined;
  }

  /**
   * Connects and opens JetStream. The servers and the credentials of the options win over those of
   * `.native(...)`.
   * @throws {ConfigLoadError} when the config of the broker is missing or wrong;
   * {DeveloperError} `leyyo.broker.nats.missing-servers` for an empty list of servers.
   */
  protected async open(): Promise<void> {
    if (this._connected !== undefined) {
      return;
    }
    const { servers, user, password, token } = this.resolved();
    if (servers.length === 0) {
      throw new DeveloperError('leyyo.broker.nats.missing-servers', 'Give at least one server', {
        broker: this.name,
        hint: 'The NATS client needs at least one server address to connect to.',
        fix: `Set BROKER_NATS_SERVERS=h1:4222;h2:4222 (BROKER_NATS_<NAME>_SERVERS for "${this.name}"), or .configure({ servers: ['localhost:4222'] }).`,
      });
    }
    const own = { servers, user, pass: password, token };
    for (const key of ['servers', 'user', 'pass', 'token'] as const) {
      if (own[key] !== undefined && this._library[key] !== undefined) {
        log.warn(`${key} of .native(...) is overridden by the options`, { broker: this.name });
      }
    }
    const client = await connectNats({
      name: `${systemInfo.serviceName ?? 'leyyo'}.${this.name}`,
      ...this._library,
      servers: [...servers],
      ...(user === undefined ? {} : { user }),
      ...(password === undefined ? {} : { pass: password }),
      ...(token === undefined ? {} : { token }),
    });
    try {
      this._connected = { client, js: jetstream(client), jsm: await jetstreamManager(client) };
    } catch (e) {
      await client.close();
      throw e;
    }
  }

  protected async disconnect(): Promise<void> {
    const connected = this._connected;
    this._connected = undefined;
    if (connected !== undefined) {
      await connected.client.close();
    }
  }

  protected async send(topic: string, messages: readonly WireMessage[]): Promise<void> {
    const { js } = this._ready();
    for (const m of messages) {
      const headers = natsHeaders();
      for (const [name, value] of Object.entries(m.headers)) {
        headers.set(name, value);
      }
      if (m.key !== undefined) {
        headers.set(KEY_HEADER, m.key);
      }
      await js.publish(topic, m.value, { msgID: randomUUID(), headers });
    }
  }

  protected async createTopics(topics: readonly string[]): Promise<void> {
    const { jsm } = this._ready();
    for (const topic of topics) {
      // Adding a stream with the same settings again changes nothing.
      await jsm.streams.add({
        name: BrokerNats.streamOf(topic),
        subjects: [topic],
        storage: 'file',
      });
    }
  }

  protected async consume(options: WireConsumerOptions): Promise<WireConsumer> {
    const loops = await Promise.all(options.topics.map((t) => this._consumeStream(t, options)));
    return {
      stop: async () => {
        await Promise.all(loops.map((l) => l.stop()));
      },
    };
  }

  /** Creates (or finds) the consumer of a group on the stream of a topic and starts its loop. */
  private async _consumeStream(topic: string, options: WireConsumerOptions): Promise<StreamLoop> {
    const { js, jsm } = this._ready();
    const stream = BrokerNats.streamOf(topic);
    const ackWaitMs = this.resolved().ackWaitMs ?? 60_000;
    const settings: Partial<ConsumerConfig> = {
      ack_policy: AckPolicy.Explicit,
      deliver_policy: options.fromBeginning ? DeliverPolicy.All : DeliverPolicy.New,
      ack_wait: nanos(ackWaitMs),
      // Retries happen in the process; a message the base could not handle comes again.
      max_deliver: -1,
      ...(options.isBroadcast
        ? { inactive_threshold: nanos(BROADCAST_INACTIVE_MS) }
        : { durable_name: options.group.replaceAll('.', '_') }),
    };
    const name = await this._ensureConsumer(stream, settings);
    const consumer = await js.consumers.get(stream, name);
    const messages = await consumer.consume({ max_messages: this.resolved().concurrency ?? 1 });
    const done = (async () => {
      for await (const message of messages) {
        await this._handleOne(topic, message, options, ackWaitMs);
      }
    })().catch((e: unknown) => {
      log.error('a consumer stopped', e, { stream, group: options.group });
    });
    return {
      stop: async () => {
        await messages.close();
        await done;
        if (options.isBroadcast) {
          await jsm.consumers.delete(stream, name).catch(() => false);
        }
      },
    };
  }

  /** The consumer's name: the durable one of a group, or the one the server gave a broadcast. */
  private async _ensureConsumer(
    stream: string,
    settings: Partial<ConsumerConfig>,
  ): Promise<string> {
    const { jsm } = this._ready();
    const durable = settings.durable_name;
    try {
      return (await jsm.consumers.add(stream, settings)).name;
    } catch (e) {
      // A group that exists keeps its first settings (e.g. where it started).
      if (
        durable !== undefined &&
        (await jsm.consumers.info(stream, durable).catch(() => undefined))
      ) {
        return durable;
      }
      throw e;
    }
  }

  /** Hands one message to the base; acknowledges it when handled, or asks for it again. */
  private async _handleOne(
    topic: string,
    message: JsMsg,
    options: WireConsumerOptions,
    ackWaitMs: number,
  ): Promise<void> {
    const headers: Record<string, string> = {};
    let key: string | undefined;
    let messageId: string | undefined;
    for (const name of message.headers?.keys() ?? []) {
      const value = message.headers?.get(name) ?? '';
      if (name === KEY_HEADER) {
        key = value;
      } else if (name === ID_HEADER) {
        messageId = value;
      } else {
        headers[name] = value;
      }
    }
    // Retries in the process may outlast the server's wait; progress signals keep the message.
    const working = setInterval(
      () => {
        message.working();
      },
      Math.max(1000, Math.floor(ackWaitMs / 2)),
    );
    try {
      await options.onMessage(topic, {
        ...(key === undefined ? {} : { key }),
        value: message.string(),
        headers,
        messageId: messageId ?? `${message.info.stream}:${String(message.seq)}`,
        writeCallFields: () => {
          natsCall.setAll({ stream: message.info.stream, sequence: message.info.streamSequence });
        },
      });
      message.ack();
    } catch (e) {
      log.error('a message comes again', e, { topic, group: options.group });
      message.nak();
    } finally {
      clearInterval(working);
    }
  }

  private _ready(): Connected {
    if (this._connected === undefined) {
      throw new DeveloperError(
        'leyyo.broker.not-open',
        'The NATS connection exists once the broker is connected',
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
