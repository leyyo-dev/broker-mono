import { createHash, randomUUID } from 'node:crypto';
import { config, DeveloperError, logger } from '@leyyo/core';
import {
  Broker,
  BrokerSetup,
  type BrokerSetupOptions,
  type WireConsumer,
  type WireConsumerOptions,
  type WireMessage,
} from '@leyyo/broker';
import {
  isServiceBusError,
  ServiceBusAdministrationClient,
  ServiceBusClient,
  type CreateSubscriptionOptions,
  type ServiceBusReceivedMessage,
  type ServiceBusReceiver,
  type ServiceBusSender,
  type TokenCredential,
} from '@azure/service-bus';
import { AzureServiceBusConfig } from './config/service-bus.config.ts';

/** The clients of the Azure library: one for messages, one for topics and subscriptions. */
export interface AzureServiceBusClient {
  readonly messages: ServiceBusClient;
  readonly admin: ServiceBusAdministrationClient;
}

/** The options of `.azure(...)`: where the clients connect and how consumers work. */
export interface AzureServiceBusOptions {
  /** The connection string of the namespace; `AZURE_SERVICEBUS_CONNECTION_STRING` when left out. */
  readonly connectionString?: string;
  /** The namespace, e.g. `acme.servicebus.windows.net`, with `credential`, instead of a string. */
  readonly namespace?: string;
  /** The credential of `namespace`, e.g. a `DefaultAzureCredential` of `@azure/identity`. */
  readonly credential?: TokenCredential;
  /**
   * Another connection string for creating topics and subscriptions, when it differs from the
   * one for messages (the emulator answers them on another port).
   */
  readonly adminConnectionString?: string;
  /** Sessions (or, without sessions, messages) a consumer works on at once; 1 by default. */
  readonly concurrency?: number;
  /**
   * Sessions: a message's key is its session (the topic without a key), so messages of one key keep
   * their order, as the broker promises; true by default. `false` gives more throughput, no order.
   */
  readonly sessions?: boolean;
}

/** Options an Azure setup collects, by setup method. */
export interface AzureServiceBusSetupOptions extends BrokerSetupOptions {
  readonly azure?: AzureServiceBusOptions;
}

/** The setup of `AzureServiceBusBroker`: `.azure(...)`, `.broker(...)`, `.attach()`. */
export class AzureServiceBusSetup extends BrokerSetup<
  AzureServiceBusBroker,
  AzureServiceBusSetupOptions
> {
  /** The connection and how consumers work. */
  azure(options: AzureServiceBusOptions): this {
    return this.set('azure', options);
  }
}

const DLQ = '.dlq';
const KEY_HEADER = 'message-key';
const MAX_SUBSCRIPTION = 50;
/** The subscription that keeps the dead letters of a `<topic>.dlq`. */
const DEAD_LETTERS = 'dead-letters';
/**
 * Retries happen in the process, within one delivery; a message comes again only when its dead
 * letter could not be written. Service Bus moves it aside after this many (its default).
 */
const MAX_DELIVERY = 10;
const LOCK_RENEWAL_MS = 30 * 60_000;
const IDLE_MS = 1000;
const BATCH = 10;
/** A broadcast subscription of an instance that is gone is removed after five minutes, the least. */
const BROADCAST_IDLE = 'PT5M';

/** What waiting for a session gave: a receiver, nothing (stopped) or an error. */
interface NextSession {
  readonly receiver?: ServiceBusReceiver;
  readonly error?: unknown;
}

const log = logger.named('leyyo.broker.azure');

const wait = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

/** Errors of `acceptNextSession` that only say no session is waiting now. */
const isNoSession = (e: unknown): boolean =>
  isServiceBusError(e) && (e.code === 'SessionCannotBeLocked' || e.code === 'ServiceTimeout');

/**
 * A broker on Azure Service Bus: a topic is a Service Bus topic of the same name, a consumer group a
 * subscription of each of its topics, named after the group, so every group gets every message and
 * the instances of a group share them:
 * `AzureServiceBusBroker.create('main').azure({ connectionString }).attach()`. Without options it
 * reads `AZURE_SERVICEBUS_CONNECTION_STRING` when it connects.
 *
 * Subscriptions use sessions by default: a message's key is its session, so messages of one key keep
 * their order. A broadcast group gets subscriptions removed when it stops (or five minutes after its
 * instance is gone). `<topic>.dlq` has a `dead-letters` subscription, so dead letters are kept
 * until read. A subscription gets the messages published after it was created: `fromBeginning` has
 * nothing to replay.
 */
export class AzureServiceBusBroker extends Broker<AzureServiceBusClient> {
  private readonly _options: AzureServiceBusOptions;
  private _client: AzureServiceBusClient | undefined;
  private readonly _senders = new Map<string, ServiceBusSender>();

  /** The setup of an Azure Service Bus broker. */
  static create(name?: string): AzureServiceBusSetup {
    return new AzureServiceBusSetup(name, (o, n) => new AzureServiceBusBroker(n, o));
  }

  protected constructor(name: string | undefined, options: Readonly<AzureServiceBusSetupOptions>) {
    super('azure-servicebus', name, options.broker);
    this._options = options.azure ?? {};
  }

  /** The subscription of a group: its name, or within 50 characters with a hash at the end. */
  static subscriptionOf(group: string): string {
    if (group.length <= MAX_SUBSCRIPTION) {
      return group;
    }
    const hash = createHash('sha256').update(group).digest('hex').slice(0, 8);
    return `${group.slice(0, MAX_SUBSCRIPTION - 9)}-${hash}`;
  }

  /**
   * The clients.
   * @throws {DeveloperError} `leyyo.broker.azure.not-connected` before `connect`.
   */
  get native(): AzureServiceBusClient {
    return this._ready();
  }

  /** Whether the clients are open. */
  get isConnected(): boolean {
    return this._client !== undefined;
  }

  /**
   * Opens the clients and checks that the namespace answers.
   * @throws {DeveloperError} `leyyo.broker.azure.missing-connection` when neither the code nor
   * `AZURE_SERVICEBUS_CONNECTION_STRING` gives a connection.
   */
  async connect(): Promise<void> {
    if (this._client !== undefined) {
      return;
    }
    const { namespace, credential, adminConnectionString } = this._options;
    let client: AzureServiceBusClient;
    if (namespace !== undefined && credential !== undefined) {
      client = {
        messages: new ServiceBusClient(namespace, credential),
        admin:
          adminConnectionString === undefined
            ? new ServiceBusAdministrationClient(namespace, credential)
            : new ServiceBusAdministrationClient(adminConnectionString),
      };
    } else {
      const connection =
        this._options.connectionString ?? config.get(AzureServiceBusConfig).connectionString;
      if (connection === undefined || connection === '') {
        throw new DeveloperError(
          'leyyo.broker.azure.missing-connection',
          'Give the Service Bus connection in .azure({ connectionString }) or AZURE_SERVICEBUS_CONNECTION_STRING',
          { broker: this.name },
        );
      }
      client = {
        messages: new ServiceBusClient(connection),
        admin: new ServiceBusAdministrationClient(adminConnectionString ?? connection),
      };
    }
    try {
      await client.admin.topicExists('leyyo-connection-check');
    } catch (e) {
      await client.messages.close();
      throw e;
    }
    this._client = client;
  }

  protected async disconnect(): Promise<void> {
    const client = this._client;
    this._client = undefined;
    const senders = [...this._senders.values()];
    this._senders.clear();
    await Promise.allSettled(senders.map((s) => s.close()));
    await client?.messages.close();
  }

  protected async send(topic: string, messages: readonly WireMessage[]): Promise<void> {
    const sender = this._senderOf(topic);
    for (const m of messages) {
      await sender.sendMessages({
        body: Buffer.from(m.value, 'utf8'),
        messageId: randomUUID(),
        contentType: m.headers['content-type'] ?? 'application/json',
        applicationProperties: {
          ...m.headers,
          ...(m.key === undefined ? {} : { [KEY_HEADER]: m.key }),
        },
        ...(this._hasSessions() ? { sessionId: m.key ?? topic } : {}),
      });
    }
  }

  protected async createTopics(topics: readonly string[]): Promise<void> {
    const { admin } = this._ready();
    for (const topic of topics) {
      if (!(await admin.topicExists(topic))) {
        await admin.createTopic(topic).catch(async (e: unknown) => {
          // Another instance may have created it meanwhile.
          if (!(await admin.topicExists(topic))) {
            throw e;
          }
        });
      }
      if (topic.endsWith(DLQ)) {
        // Without a subscription, a topic drops what it gets; the dead letters wait in this one.
        await this._subscribe(topic, DEAD_LETTERS, false);
      }
    }
  }

  protected async consume(options: WireConsumerOptions): Promise<WireConsumer> {
    const { admin } = this._ready();
    const subscription = AzureServiceBusBroker.subscriptionOf(options.group);
    for (const topic of options.topics) {
      await this._subscribe(topic, subscription, options.isBroadcast);
    }
    const abort = new AbortController();
    const workers = Math.max(1, this._options.concurrency ?? 1);
    const loops = options.topics.flatMap((topic) =>
      Array.from({ length: this._hasSessions() ? workers : 1 }, () =>
        this._work(topic, subscription, options, abort.signal),
      ),
    );
    return {
      stop: async () => {
        abort.abort();
        await Promise.all(loops);
        if (options.isBroadcast) {
          await Promise.allSettled(
            options.topics.map((t) => admin.deleteSubscription(t, subscription)),
          );
        }
      },
    };
  }

  /** Creates the subscription of a topic when missing. */
  private async _subscribe(topic: string, name: string, isBroadcast: boolean): Promise<void> {
    const { admin } = this._ready();
    if (await admin.subscriptionExists(topic, name)) {
      return;
    }
    const settings: CreateSubscriptionOptions = {
      requiresSession: this._hasSessions(),
      maxDeliveryCount: MAX_DELIVERY,
      ...(isBroadcast ? { autoDeleteOnIdle: BROADCAST_IDLE } : {}),
    };
    await admin.createSubscription(topic, name, settings).catch(async (e: unknown) => {
      if (!(await admin.subscriptionExists(topic, name))) {
        throw e;
      }
    });
  }

  /** Takes a receiver (the next session with sessions) and drains it, until stopped. */
  private async _work(
    topic: string,
    subscription: string,
    options: WireConsumerOptions,
    signal: AbortSignal,
  ): Promise<void> {
    const { messages } = this._ready();
    const isStopped = (): boolean => signal.aborted;
    const receiverOptions = {
      maxAutoLockRenewalDurationInMs: LOCK_RENEWAL_MS,
      skipParsingBodyAsJson: true,
    };
    let plain: ServiceBusReceiver | undefined;
    try {
      while (!isStopped()) {
        const next = this._hasSessions()
          ? await this._nextSession(topic, subscription, receiverOptions, signal)
          : { receiver: (plain ??= messages.createReceiver(topic, subscription, receiverOptions)) };
        if (isStopped()) {
          return;
        }
        if (next.error !== undefined) {
          if (!isNoSession(next.error)) {
            log.error('receiving failed; trying again', next.error, {
              topic,
              group: options.group,
            });
            await wait(1000);
          }
          continue;
        }
        const receiver = next.receiver;
        if (receiver === undefined) {
          return;
        }
        try {
          await this._drain(receiver, topic, options, isStopped);
        } finally {
          if (receiver !== plain) {
            await receiver.close().catch(() => undefined);
          }
        }
      }
    } finally {
      await plain?.close().catch(() => undefined);
    }
  }

  /**
   * The next session, nothing once stopped, or the error of waiting. Waiting for a session may not end at once when
   * it is aborted, so stopping does not wait for it; a session it gets later is closed.
   */
  private _nextSession(
    topic: string,
    subscription: string,
    options: {
      readonly maxAutoLockRenewalDurationInMs: number;
      readonly skipParsingBodyAsJson: boolean;
    },
    signal: AbortSignal,
  ): Promise<NextSession> {
    const accepting = this._ready().messages.acceptNextSession(topic, subscription, {
      ...options,
      abortSignal: signal,
    });
    return new Promise((resolve) => {
      const onAbort = (): void => {
        resolve({});
      };
      signal.addEventListener('abort', onAbort, { once: true });
      accepting.then(
        async (receiver) => {
          signal.removeEventListener('abort', onAbort);
          if (signal.aborted) {
            await receiver.close().catch(() => undefined);
            resolve({});
          } else {
            resolve({ receiver });
          }
        },
        (e: unknown) => {
          signal.removeEventListener('abort', onAbort);
          resolve(signal.aborted ? {} : { error: e });
        },
      );
    });
  }

  /** Handles the messages of a receiver until it has none for a moment (or a message fails). */
  private async _drain(
    receiver: ServiceBusReceiver,
    topic: string,
    options: WireConsumerOptions,
    isStopped: () => boolean,
  ): Promise<void> {
    while (!isStopped()) {
      const batch = await receiver.receiveMessages(BATCH, { maxWaitTimeInMs: IDLE_MS });
      if (batch.length === 0) {
        return;
      }
      for (const [index, message] of batch.entries()) {
        if (!(await this._handleOne(receiver, topic, message, options))) {
          // The rest come again after the failed one, so the order holds.
          await Promise.allSettled(batch.slice(index + 1).map((m) => receiver.abandonMessage(m)));
          return;
        }
      }
    }
  }

  /** Hands one message to the base; completes it when handled, or gives it back. */
  private async _handleOne(
    receiver: ServiceBusReceiver,
    topic: string,
    message: ServiceBusReceivedMessage,
    options: WireConsumerOptions,
  ): Promise<boolean> {
    const headers: Record<string, string> = {};
    let key: string | undefined;
    for (const [name, value] of Object.entries(message.applicationProperties ?? {})) {
      if (typeof value !== 'string') {
        continue;
      }
      if (name === KEY_HEADER) {
        key = value;
      } else {
        headers[name] = value;
      }
    }
    const body = message.body as unknown;
    try {
      await options.onMessage(topic, {
        ...(key === undefined ? {} : { key }),
        value: Buffer.isBuffer(body) ? body.toString('utf8') : String(body),
        headers,
        ...(message.messageId === undefined ? {} : { messageId: String(message.messageId) }),
      });
      await receiver.completeMessage(message);
      return true;
    } catch (e) {
      log.error('a message comes again', e, { topic, group: options.group });
      await receiver.abandonMessage(message).catch(() => undefined);
      return false;
    }
  }

  /** The sender of a topic, kept for the connection. */
  private _senderOf(topic: string): ServiceBusSender {
    let sender = this._senders.get(topic);
    if (sender === undefined) {
      sender = this._ready().messages.createSender(topic);
      this._senders.set(topic, sender);
    }
    return sender;
  }

  private _hasSessions(): boolean {
    return this._options.sessions ?? true;
  }

  private _ready(): AzureServiceBusClient {
    if (this._client === undefined) {
      throw new DeveloperError(
        'leyyo.broker.azure.not-connected',
        'The Service Bus clients exist once the broker is connected',
        { broker: this.name },
      );
    }
    return this._client;
  }
}
