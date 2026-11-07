import { randomUUID } from 'node:crypto';
import { config, DeveloperError, logger, systemInfo } from '@leyyo/core';
import {
  Broker,
  BrokerSetup,
  type BrokerSetupOptions,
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
import { NatsConfig } from './config/nats.config.ts';
import { natsCall } from './nats-call.ctx.ts';

/** The connection of the nats.js client. */
export type NatsClient = NatsConnection;

/** The options of `.nats(...)`: the connection's options and how consumers work. */
export interface NatsOptions extends NodeConnectionOptions {
  /**
   * Messages a consumer pulls at once; 1 by default, which keeps the order of a stream. They are
   * handled one after the other.
   */
  readonly concurrency?: number;
  /**
   * How long the server waits for a message to be acknowledged before it sends it again; 60000 ms
   * by default. A handler that runs longer keeps its message with progress signals.
   */
  readonly ackWaitMs?: number;
}

/** Options a NATS setup collects, by setup method. */
export interface NatsSetupOptions extends BrokerSetupOptions {
  readonly nats?: NatsOptions;
}

/** The setup of `NatsBroker`: `.nats(...)`, `.broker(...)`, `.attach()`. */
export class NatsSetup extends BrokerSetup<NatsBroker, NatsSetupOptions> {
  /** The connection's options (servers, auth, tls) and how consumers work. */
  nats(options: NatsOptions): this {
    return this.set('nats', options);
  }
}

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
 * `NatsBroker.create('main').nats({ servers: ['localhost:4222'] }).attach()`. Without servers in
 * code it reads `NATS_SERVERS` when it connects.
 *
 * A topic is the subject of a stream of its own (the topic with `_` for its dots, kept on disk); a
 * consumer group is a durable pull consumer of that stream, so every group gets every message and
 * the instances of a group share them. A broadcast group gets a consumer of its own that the server
 * removes when its instance is gone. `<topic>.dlq` is a stream too, so dead letters are kept.
 */
export class NatsBroker extends Broker<NatsClient> {
  private readonly _options: NatsOptions;
  private _connected: Connected | undefined;

  /** The setup of a NATS broker. */
  static create(name?: string): NatsSetup {
    return new NatsSetup(name, (o, n) => new NatsBroker(n, o));
  }

  protected constructor(name: string | undefined, options: Readonly<NatsSetupOptions>) {
    super('nats', name, options.broker);
    this._options = options.nats ?? {};
  }

  /** The stream of a topic: its name with `_` for the dots, which stream names cannot have. */
  static streamOf(topic: string): string {
    return topic.replaceAll('.', '_');
  }

  /**
   * The connection.
   * @throws {DeveloperError} `leyyo.broker.nats.not-connected` before `connect`.
   */
  get native(): NatsClient {
    return this._ready().client;
  }

  /** Whether the connection is open. */
  get isConnected(): boolean {
    return this._connected !== undefined;
  }

  /**
   * Connects and opens JetStream.
   * @throws {DeveloperError} `leyyo.broker.nats.missing-servers` when neither the code nor
   * `NATS_SERVERS` gives servers.
   */
  async connect(): Promise<void> {
    if (this._connected !== undefined) {
      return;
    }
    // `concurrency` and `ackWaitMs` are for consumers, not options of the connection.
    const options: NodeConnectionOptions = { ...this._options };
    Reflect.deleteProperty(options, 'concurrency');
    Reflect.deleteProperty(options, 'ackWaitMs');
    const servers = options.servers ?? config.get(NatsConfig).servers;
    if (servers === undefined || servers.length === 0) {
      throw new DeveloperError(
        'leyyo.broker.nats.missing-servers',
        'Give the NATS servers in .nats({ servers }) or NATS_SERVERS',
        { broker: this.name },
      );
    }
    const client = await connectNats({
      name: `${systemInfo.serviceName ?? 'leyyo'}.${this.name}`,
      ...options,
      servers,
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
        name: NatsBroker.streamOf(topic),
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
    const stream = NatsBroker.streamOf(topic);
    const ackWaitMs = this._options.ackWaitMs ?? 60_000;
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
    const messages = await consumer.consume({ max_messages: this._options.concurrency ?? 1 });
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
        'leyyo.broker.nats.not-connected',
        'The NATS connection exists once the broker is connected',
        { broker: this.name },
      );
    }
    return this._connected;
  }
}
