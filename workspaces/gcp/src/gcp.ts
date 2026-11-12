import { createHash } from 'node:crypto';
import { DeveloperError, logger } from '@leyyo/core';
import {
  BrokerBase,
  BrokerSetup,
  type BrokerSettings,
  type WireConsumer,
  type WireConsumerOptions,
  type WireMessage,
} from '@leyyo/broker';
import {
  PubSub,
  type ClientConfig,
  type CreateSubscriptionOptions,
  type Message,
  type Subscription,
  type Topic,
} from '@google-cloud/pubsub';
import { BrokerGcpConfig, type BrokerGcpOptions } from './config/gcp.config.ts';

/** The client of the Google Cloud library. */
export type GooglePubSubClient = PubSub;

/** The library's own options of `.native(...)`: credentials, key files, gRPC settings. */
export type BrokerGcpNative = ClientConfig;

/**
 * The setup of `BrokerGcp`: `.configure(...)`, `.native(...)` with the options of the client (the
 * `projectId` and the emulator of the options win), `.attach()`.
 */
export class BrokerGcpSetup extends BrokerSetup<
  BrokerGcp,
  BrokerGcpOptions,
  BrokerGcpOptions,
  BrokerGcpNative
> {}

const DLQ = '.dlq';
const KEY_HEADER = 'message-key';
const MAX_NAME = 255;
/** gRPC `ALREADY_EXISTS`: creating a topic or a subscription that is there. */
const ALREADY_EXISTS = 6;
/** Unread messages and dead letters are kept as long as Pub/Sub allows: 7 days. */
const RETENTION_SECONDS = 7 * 24 * 3600;
/** A broadcast subscription of an instance that is gone is removed after a day, the least allowed. */
const BROADCAST_TTL_SECONDS = 24 * 3600;
const ACK_DEADLINE_SECONDS = 60;

const log = logger.named('leyyo.broker.gcp');

const isAlreadyThere = (e: unknown): boolean =>
  typeof e === 'object' && e !== null && (e as { code?: unknown }).code === ALREADY_EXISTS;

/**
 * A broker on Google Cloud Pub/Sub: a topic is a Pub/Sub topic of the same name, a consumer group a
 * subscription per topic (`<group>--<topic>`), so every group gets every message and the instances
 * of a group share them: `BrokerGcp.create().configure(BROKER_GCP_CONFIG).attach()` reads `BROKER_GCP_*`,
 * `.configure({ projectId: 'acme' })` takes the options. Without a project the library finds it in
 * the credentials; `emulatorHost` points it at the emulator.
 *
 * Delivery is ordered by default: a message's key is its ordering key. A broadcast group gets
 * subscriptions that are removed when it stops (or a day after its instance is gone). `<topic>.dlq`
 * also gets a subscription, so dead letters are kept (7 days). A subscription gets the messages
 * published after it was created: `fromBeginning` has nothing to replay.
 */
export class BrokerGcp extends BrokerBase<GooglePubSubClient, BrokerGcpOptions> {
  private readonly _library: BrokerGcpNative;
  private _client: PubSub | undefined;
  private readonly _topics = new Map<string, Topic>();

  /** The setup of a Google Cloud Pub/Sub broker. */
  static create(name?: string): BrokerGcpSetup {
    return new BrokerGcpSetup(
      name,
      (settings, n, library) => new BrokerGcp(n, settings, library),
      BrokerGcpConfig,
    );
  }

  protected constructor(
    name: string,
    settings: BrokerSettings<BrokerGcpOptions, BrokerGcpOptions>,
    library: BrokerGcpNative | undefined,
  ) {
    super('gcp-pubsub', name, settings, library);
    this._library = library ?? {};
  }

  /** The subscription of a group on a topic: `<group>--<topic>`; a long one ends with a hash. */
  static subscriptionOf(group: string, topic: string): string {
    const name = `${group}--${topic}`;
    if (name.length <= MAX_NAME) {
      return name;
    }
    const hash = createHash('sha256').update(name).digest('hex').slice(0, 8);
    return `${name.slice(0, MAX_NAME - 9)}-${hash}`;
  }

  /**
   * The client.
   * @throws {DeveloperError} `leyyo.broker.not-open` before `connect`.
   */
  get native(): GooglePubSubClient {
    return this._ready();
  }

  /** Whether the client is open. */
  get isConnected(): boolean {
    return this._client !== undefined;
  }

  /**
   * Opens the client and checks that Pub/Sub answers. The project and the emulator of the options
   * win over those of `.native(...)`.
   * @throws {ConfigLoadError} when the config of the broker is wrong.
   */
  protected async open(): Promise<void> {
    if (this._client !== undefined) {
      return;
    }
    const { projectId, emulatorHost } = this.resolved();
    if (projectId !== undefined && this._library.projectId !== undefined) {
      log.warn('projectId of .native(...) is overridden by the options', { broker: this.name });
    }
    if (emulatorHost !== undefined && this._library.apiEndpoint !== undefined) {
      log.warn('apiEndpoint of .native(...) is overridden by the options', { broker: this.name });
    }
    const client = new PubSub({
      ...this._library,
      ...(projectId === undefined ? {} : { projectId }),
      ...(emulatorHost === undefined ? {} : { apiEndpoint: emulatorHost, emulatorMode: true }),
    });
    try {
      await client.getTopics({ pageSize: 1, autoPaginate: false });
    } catch (e) {
      await client.close();
      throw e;
    }
    this._client = client;
  }

  protected async disconnect(): Promise<void> {
    const client = this._client;
    this._client = undefined;
    const topics = [...this._topics.values()];
    this._topics.clear();
    await Promise.allSettled(topics.map((t) => t.flush()));
    await client?.close();
  }

  protected async send(topic: string, messages: readonly WireMessage[]): Promise<void> {
    const target = this._topicOf(topic);
    const isOrdered = this._isOrdered();
    for (const m of messages) {
      const orderingKey = m.key ?? topic;
      try {
        await target.publishMessage({
          data: Buffer.from(m.value, 'utf8'),
          attributes: { ...m.headers, ...(m.key === undefined ? {} : { [KEY_HEADER]: m.key }) },
          ...(isOrdered ? { orderingKey } : {}),
        });
      } catch (e) {
        // A failed ordered publish pauses its key; the next publish of it may go again.
        if (isOrdered) {
          target.resumePublishing(orderingKey);
        }
        throw e;
      }
    }
  }

  protected async createTopics(topics: readonly string[]): Promise<void> {
    const client = this._ready();
    for (const topic of topics) {
      await client.createTopic(topic).catch((e: unknown) => {
        if (!isAlreadyThere(e)) {
          throw e;
        }
      });
      if (topic.endsWith(DLQ)) {
        // Without a subscription, Pub/Sub drops what it gets; the dead letters wait in this one.
        await this._subscribe(topic, topic, false);
      }
    }
  }

  protected async consume(options: WireConsumerOptions): Promise<WireConsumer> {
    const client = this._ready();
    // A replay reads the subscription that keeps the dead letters of the .dlq topic.
    const names = options.topics.map((t) =>
      options.isKept === true ? t : BrokerGcp.subscriptionOf(options.group, t),
    );
    for (const [index, topic] of options.topics.entries()) {
      await this._subscribe(names[index] ?? '', topic, options.isBroadcast);
    }
    const subscriptions = names.map((name) =>
      client.subscription(name, {
        flowControl: { maxMessages: this.resolved().concurrency ?? 1, allowExcessMessages: false },
      }),
    );
    const chains = subscriptions.map((s, index) =>
      this._listen(s, options.topics[index] ?? '', options),
    );
    return {
      stop: async () => {
        await Promise.all(subscriptions.map((s) => s.close()));
        await Promise.all(chains.map((c) => c.drain()));
        if (options.isBroadcast) {
          await Promise.allSettled(subscriptions.map((s) => s.delete()));
        }
      },
    };
  }

  /** Creates the subscription of a topic when missing. */
  private async _subscribe(name: string, topic: string, isBroadcast: boolean): Promise<void> {
    const settings: CreateSubscriptionOptions = {
      ackDeadlineSeconds: ACK_DEADLINE_SECONDS,
      messageRetentionDuration: { seconds: RETENTION_SECONDS },
      enableMessageOrdering: this._isOrdered(),
      ...(isBroadcast ? { expirationPolicy: { ttl: { seconds: BROADCAST_TTL_SECONDS } } } : {}),
    };
    await this._ready()
      .createSubscription(topic, name, settings)
      .catch((e: unknown) => {
        if (!isAlreadyThere(e)) {
          throw e;
        }
      });
  }

  /**
   * Hands the messages of a subscription to the base one after the other, in the order they
   * came; acknowledges a handled one, and asks for one again that could not be handled.
   */
  private _listen(
    subscription: Subscription,
    topic: string,
    options: WireConsumerOptions,
  ): { readonly drain: () => Promise<void> } {
    let chain = Promise.resolve();
    subscription.on('message', (message: Message) => {
      chain = chain.then(() => this._handleOne(topic, message, options));
    });
    subscription.on('error', (e: unknown) => {
      log.error('a subscription failed', e, { topic, group: options.group });
    });
    return { drain: () => chain };
  }

  private async _handleOne(
    topic: string,
    message: Message,
    options: WireConsumerOptions,
  ): Promise<void> {
    const { [KEY_HEADER]: key, ...headers } = message.attributes;
    try {
      await options.onMessage(topic, {
        ...(key === undefined ? {} : { key }),
        value: message.data.toString('utf8'),
        headers,
        messageId: message.id,
      });
      message.ack();
    } catch (e) {
      log.error('a message comes again', e, { topic, group: options.group });
      message.nack();
    }
  }

  /** The publisher of a topic, kept for the connection. */
  private _topicOf(topic: string): Topic {
    let target = this._topics.get(topic);
    if (target === undefined) {
      target = this._ready().topic(topic, { messageOrdering: this._isOrdered() });
      this._topics.set(topic, target);
    }
    return target;
  }

  private _isOrdered(): boolean {
    return this.resolved().ordering ?? true;
  }

  private _ready(): PubSub {
    if (this._client === undefined) {
      throw new DeveloperError(
        'leyyo.broker.not-open',
        'The Pub/Sub client exists once the broker is connected',
        {
          broker: this.name,
          hint: 'The client of the library is made when the broker connects; BrokerHost connects every broker at bootstrap.',
          fix: 'Read .native after bootstrap, e.g. in a handler or a method called later, or await broker.connect() before it.',
        },
      );
    }
    return this._client;
  }
}
