import { createHash } from 'node:crypto';
import { DeveloperError, logger } from '@leyyo/core';
import {
  Broker,
  BrokerSetup,
  type BrokerSetupOptions,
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

/** The client of the Google Cloud library. */
export type GooglePubSubClient = PubSub;

/** The options of `.gcp(...)`: the client's options (project, credentials) and how consumers work. */
export interface GooglePubSubOptions extends ClientConfig {
  /** Messages a consumer handles at once; 1 by default, one after the other. */
  readonly concurrency?: number;
  /**
   * Ordered delivery: a message's key is its ordering key (the topic without a key), so messages of
   * one key keep their order, as the broker promises; true by default. `false` gives more
   * throughput, no order.
   */
  readonly ordering?: boolean;
}

/** Options a Google Cloud setup collects, by setup method. */
export interface GooglePubSubSetupOptions extends BrokerSetupOptions {
  readonly gcp?: GooglePubSubOptions;
}

/** The setup of `GooglePubSubBroker`: `.gcp(...)`, `.broker(...)`, `.attach()`. */
export class GooglePubSubSetup extends BrokerSetup<GooglePubSubBroker, GooglePubSubSetupOptions> {
  /** The client's options (project, credentials, endpoint) and how consumers work. */
  gcp(options: GooglePubSubOptions): this {
    return this.set('gcp', options);
  }
}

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
 * of a group share them: `GooglePubSubBroker.create('main').gcp({ projectId: 'acme' }).attach()`.
 * Without options the library finds the project and the credentials itself; `PUBSUB_EMULATOR_HOST`
 * points it at the emulator.
 *
 * Delivery is ordered by default: a message's key is its ordering key. A broadcast group gets
 * subscriptions that are removed when it stops (or a day after its instance is gone). `<topic>.dlq`
 * also gets a subscription, so dead letters are kept (7 days). A subscription gets the messages
 * published after it was created: `fromBeginning` has nothing to replay.
 */
export class GooglePubSubBroker extends Broker<GooglePubSubClient> {
  private readonly _options: GooglePubSubOptions;
  private _client: PubSub | undefined;
  private readonly _topics = new Map<string, Topic>();

  /** The setup of a Google Cloud Pub/Sub broker. */
  static create(name?: string): GooglePubSubSetup {
    return new GooglePubSubSetup(name, (o, n) => new GooglePubSubBroker(n, o));
  }

  protected constructor(name: string | undefined, options: Readonly<GooglePubSubSetupOptions>) {
    super('gcp-pubsub', name, options.broker);
    this._options = options.gcp ?? {};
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
   * @throws {DeveloperError} `leyyo.broker.gcp.not-connected` before `connect`.
   */
  get native(): GooglePubSubClient {
    return this._ready();
  }

  /** Whether the client is open. */
  get isConnected(): boolean {
    return this._client !== undefined;
  }

  /** Opens the client and checks that Pub/Sub answers. */
  async connect(): Promise<void> {
    if (this._client !== undefined) {
      return;
    }
    // `concurrency` and `ordering` are for the broker, not options of the client.
    const config: ClientConfig = { ...this._options };
    Reflect.deleteProperty(config, 'concurrency');
    Reflect.deleteProperty(config, 'ordering');
    const client = new PubSub(config);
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
    const names = options.topics.map((t) => GooglePubSubBroker.subscriptionOf(options.group, t));
    for (const [index, topic] of options.topics.entries()) {
      await this._subscribe(names[index] ?? '', topic, options.isBroadcast);
    }
    const subscriptions = names.map((name) =>
      client.subscription(name, {
        flowControl: { maxMessages: this._options.concurrency ?? 1, allowExcessMessages: false },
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
    return this._options.ordering ?? true;
  }

  private _ready(): PubSub {
    if (this._client === undefined) {
      throw new DeveloperError(
        'leyyo.broker.gcp.not-connected',
        'The Pub/Sub client exists once the broker is connected',
        { broker: this.name },
      );
    }
    return this._client;
  }
}
