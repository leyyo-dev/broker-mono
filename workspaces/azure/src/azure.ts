import { randomUUID } from 'node:crypto';
import { closing, connections, DeveloperError, logger, transportPolicy } from '@leyyo/core';
import {
  BROKER_DLQ_SUFFIX,
  BROKER_KEY_HEADER,
  BrokerAuthenticationError,
  BrokerBase,
  type BrokerErrorClass,
  BrokerMessageTooLargeError,
  BrokerQuotaError,
  BrokerSetup,
  BrokerTimeoutError,
  BrokerUnavailableError,
  type BrokerSettings,
  type BrokerTopicCache,
  type WireConsumer,
  type WireConsumerOptions,
  wireValueTool,
  type WireMessage,
} from '@leyyo/broker';
import type {
  CreateSubscriptionOptions,
  ServiceBusAdministrationClient,
  ServiceBusClient,
  ServiceBusError,
  ServiceBusReceivedMessage,
  ServiceBusReceiver,
  ServiceBusClientOptions,
  ServiceBusSender,
  ServiceBusSessionReceiver,
} from '@azure/service-bus';
import { azureCredentials } from '@leyyo/cloud-azure';
import {
  BrokerAzureConfig,
  type BrokerAzureConf,
  type BrokerAzureOptions,
} from './config/azure.config.ts';

/** The clients of the Azure library: one for messages, one for topics and subscriptions. */
export interface AzureServiceBusClient {
  readonly messages: ServiceBusClient;
  readonly admin: ServiceBusAdministrationClient;
}

/** The library's own options of `.native(...)`: retries, the WebSocket transport, the user agent. */
export type BrokerAzureNative = ServiceBusClientOptions;

/**
 * The setup of `BrokerAzure`: `.configure(...)`, `.native(...)` with the options of the message
 * client, `.attach()`.
 */
export class BrokerAzureSetup extends BrokerSetup<
  BrokerAzure,
  BrokerAzureOptions,
  BrokerAzureConf,
  BrokerAzureNative
> {}

const MAX_SUBSCRIPTION = 50;
/** The subscription that keeps the dead letters of a `<topic>.dlq`. */
const DEAD_LETTERS = 'dead-letters';
/**
 * Retries happen in the process, within one delivery; a message comes again only when its dead
 * letter could not be written. Service Bus moves it aside after this many (its default).
 */
const MAX_DELIVERY = 10;
/**
 * How long the lock of a message is renewed by default, and how long a session is kept before the
 * next one is taken: 30 minutes.
 */
const LOCK_RENEWAL_MS = 30 * 60_000;
/** Time beyond the tries of a message for its dead letter's publish and its completion. */
const LOCK_MARGIN_MS = 60_000;
/** How often a lock is looked at, and how long before its end it counts as lost. */
const LOCK_LOOK_MS = 1000;
/**
 * The least time a lock has left when it is given for its end to tell anything. The library renews a
 * short one at half of the time left, so below twice `LOCK_LOOK_MS` a renewed lock looks lost.
 */
const LOCK_TOLD_MS = 3 * LOCK_LOOK_MS;
/** The codes of `ServiceBusError` for a lock that is gone: nothing can be settled with it. */
const LOST_CODES: ReadonlySet<unknown> = new Set(['MessageLockLost', 'SessionLockLost']);
const IDLE_MS = 1000;
const BATCH = 10;
/** A broadcast subscription of an instance that is gone is removed after five minutes, the least. */
const BROADCAST_IDLE = 'PT5M';

/** What waiting for a session gave: a receiver, nothing (stopped) or an error. */
interface NextSession {
  readonly receiver?: ServiceBusReceiver;
  readonly error?: unknown;
}

const log = logger.named('leyyo.broker.BrokerAzure');

/** The codes of `ServiceBusError` for a busy namespace or a quota of it. */
const QUOTA_CODES = new Set(['QuotaExceeded', 'ServiceBusy']);
/**
 * Refused credentials or a missing claim: `UnauthorizedAccess` of the messaging client, an HTTP
 * 401 or 403 of the administration client.
 */
const AUTH_CODE = 'UnauthorizedAccess';
const AUTH_STATUSES = new Set([401, 403]);

/** Errors of `acceptNextSession` that only say no session is waiting now. */
const isNoSession = (e: unknown): boolean => {
  // `isServiceBusError` of the library tells it by its name; the library is loaded only when the
  // broker opens, so the same test is written here.
  const error = e as Partial<ServiceBusError> | null;
  return (
    typeof e === 'object' &&
    error?.name === 'ServiceBusError' &&
    (error.code === 'SessionCannotBeLocked' || error.code === 'ServiceTimeout')
  );
};

/**
 * A broker on Azure Service Bus: a topic is a Service Bus topic of the same name, a consumer group a
 * subscription of each of its topics, named after the group, so every group gets every message and
 * the instances of a group share them:
 * `BrokerAzure.create().configure(BROKER_AZURE_CONFIG).attach()` reads `BROKER_AZURE_*`,
 * `.configure({ connectionString })` or `.configure({ namespace, credential })` takes the options; a
 * namespace without a credential uses the Entra ID options of `@leyyo/cloud-azure`
 * (`DefaultAzureCredential` without a source).
 *
 * Subscriptions use sessions by default: a message's key is its session, so messages of one key keep
 * their order. A broadcast group gets subscriptions removed when it stops (or five minutes after its
 * instance is gone). `<topic>.dlq` has a `dead-letters` subscription, so dead letters are kept
 * until read. A subscription gets the messages published after it was created: `fromBeginning` has
 * nothing to replay.
 */
export class BrokerAzure extends BrokerBase<
  AzureServiceBusClient,
  BrokerAzureOptions,
  BrokerAzureConf
> {
  /** The prefix of the CloudEvents binding of this protocol. */
  protected override readonly cloudEventsPrefix = 'cloudEvents:';

  private readonly _library: BrokerAzureNative;
  private _client: AzureServiceBusClient | undefined;
  /** The senders of the topics (`maxTopics` of them, one AMQP link each); an evicted one is closed. */
  private readonly _senders: BrokerTopicCache<ServiceBusSender> = this.topicCache(
    'senders',
    (sender) => sender.close(),
  );

  /** The setup of an Azure Service Bus broker. */
  static create(name?: string): BrokerAzureSetup {
    return new BrokerAzureSetup(
      name,
      (settings, n, library) => new BrokerAzure(n, settings, library),
      BrokerAzureConfig,
    );
  }

  protected constructor(
    name: string,
    settings: BrokerSettings<BrokerAzureOptions, BrokerAzureConf>,
    library: BrokerAzureNative | undefined,
  ) {
    super('azure-servicebus', name, settings, library);
    this._library = library ?? {};
    // Options given in code are checked at attach; a config section when it is read.
    if ('options' in settings) {
      this._checkTransport(settings.options);
    }
  }

  /**
   * The options of the config, checked by the transport policy when they are read.
   * @throws {DeveloperError} `leyyo.core.transport.refused`, `leyyo.core.transport.no-reason`.
   */
  protected override toOptions(values: BrokerAzureConf): BrokerAzureOptions {
    const options = super.toOptions(values);
    this._checkTransport(options);
    return options;
  }

  /**
   * Reports the clients to the transport policy of `@leyyo/core` (common-1660). The Service Bus
   * library always uses TLS with the certificate verified (AMQP on 5671, the administration over
   * https), whatever the scheme of `Endpoint` (`sb://`), except for a connection string with
   * `UseDevelopmentEmulator` (any value, as the library reads it), which goes in plain text (AMQP
   * on 5672, http). Such a string goes to loopback only, unless the broker has an exception
   * (`insecure`). The messages and the administration are each reported, by the host of
   * `Endpoint` (or the namespace).
   * @throws {DeveloperError} `leyyo.core.transport.refused`, `leyyo.core.transport.no-reason`.
   */
  private _checkTransport(options: BrokerAzureOptions): void {
    const { connectionString, adminConnectionString, namespace } = options;
    const main =
      connectionString !== undefined && connectionString !== '' ? connectionString : undefined;
    const admin =
      adminConnectionString !== undefined && adminConnectionString !== ''
        ? adminConnectionString
        : main;
    for (const [kind, given] of [
      ['servicebus', main],
      ['servicebus-admin', admin],
    ] as const) {
      const parts = given === undefined ? undefined : this._partsOf(given);
      const address = parts?.endpoint ?? namespace;
      if (address === undefined || address.trim() === '') {
        continue;
      }
      transportPolicy.check({
        kind,
        name: this.name,
        address,
        tls: parts?.isEmulator === true ? 'none' : 'verified',
        hasCredentials: true,
        insecure: options.insecure,
        setting:
          'BROKER_AZURE_CONNECTION_STRING (without UseDevelopmentEmulator), or BROKER_AZURE_INSECURE_REASON',
      });
    }
  }

  /**
   * `Endpoint` of a connection string and whether it has `UseDevelopmentEmulator`, read as the
   * library reads them (`key=value` pairs separated by `;`, the keys as written).
   */
  private _partsOf(connectionString: string): {
    endpoint: string | undefined;
    isEmulator: boolean;
  } {
    const values = new Map<string, string>();
    for (const pair of connectionString.split(';')) {
      const at = pair.indexOf('=');
      if (at > 0) {
        values.set(pair.slice(0, at).trim(), pair.slice(at + 1).trim());
      }
    }
    const emulator = values.get('UseDevelopmentEmulator');
    return {
      endpoint: values.get('Endpoint'),
      isEmulator: emulator !== undefined && emulator !== '',
    };
  }

  /** The subscription of a group: its name, or within 50 characters with a hash at the end. */
  static subscriptionOf(group: string): string {
    return BrokerAzure.hashedNameOf(group, MAX_SUBSCRIPTION, '-');
  }

  /**
   * The clients.
   * @throws {DeveloperError} `leyyo.broker.not-open` before `connect`.
   */
  get native(): AzureServiceBusClient {
    return this._ready();
  }

  /** Whether the clients are open. */
  get isConnected(): boolean {
    return this._client !== undefined;
  }

  /**
   * Opens the clients and checks that the namespace answers. The credential is the `credential`
   * of the code, else the connection string, else the Entra ID credentials of `@leyyo/cloud-azure`
   * for `namespace` (`DefaultAzureCredential` without a source).
   * @throws {ConfigLoadError} when the config of the broker is wrong;
   * {DeveloperError} `leyyo.broker.azure.missing-connection` without a connection string or a
   * namespace, `leyyo.broker.azure.repeated-credential` with more than one of the code's
   * `credential`, the connection string and an Entra ID source; `leyyo.cloud.azure.*` when the
   * Entra ID options don't fit together.
   */
  protected async open(signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted();
    if (this._client !== undefined) {
      return;
    }
    const options = this.resolved();
    const { namespace, connectionString, adminConnectionString } = options;
    const hasString = connectionString !== undefined && connectionString !== '';
    const given = [
      options.credential === undefined ? undefined : 'credential',
      hasString ? 'connectionString' : undefined,
      azureCredentials.hasSource(options) ? 'entra-id' : undefined,
    ].filter((i) => i !== undefined);
    if (given.length > 1) {
      throw new DeveloperError(
        'leyyo.broker.azure.repeated-credential',
        'A Service Bus broker takes one credential: credential, a connection string or Entra ID options',
        {
          connection: this.name,
          driver: this.tech,
          given,
          hint: 'The client authenticates one way; with more it would be unclear which one the calls use.',
          fix: `Keep one on the "${this.name}" broker: credential in .configure(...), BROKER_AZURE_CONNECTION_STRING, or the Entra ID options (BROKER_AZURE_CLIENT_SECRET, _CLIENT_CERTIFICATE_PATH, _FEDERATED_TOKEN_FILE, _MANAGED_IDENTITY_CLIENT_ID) with BROKER_AZURE_NAMESPACE.`,
        },
      );
    }
    // Loaded on the first open: an application whose broker never opens never loads it.
    const { ServiceBusAdministrationClient, ServiceBusClient } = await import('@azure/service-bus');
    signal?.throwIfAborted();
    let client: AzureServiceBusClient;
    if (hasString) {
      client = {
        messages: new ServiceBusClient(connectionString, this._library),
        admin: new ServiceBusAdministrationClient(adminConnectionString ?? connectionString),
      };
    } else if (namespace !== undefined && namespace !== '') {
      const credential = options.credential ?? azureCredentials.credentialOf(options);
      client = {
        messages: new ServiceBusClient(namespace, credential, this._library),
        admin:
          adminConnectionString === undefined
            ? new ServiceBusAdministrationClient(namespace, credential)
            : new ServiceBusAdministrationClient(adminConnectionString),
      };
    } else {
      throw new DeveloperError(
        'leyyo.broker.azure.missing-connection',
        'Give the Service Bus connection string, or its namespace',
        {
          connection: this.name,
          driver: this.tech,
          hint: 'The Service Bus client needs a connection string, or a namespace with an Entra ID credential, to reach the namespace.',
          fix: `Set BROKER_AZURE_CONNECTION_STRING or BROKER_AZURE_NAMESPACE (BROKER_AZURE_<NAME>_... for "${this.name}"); with the namespace the Entra ID options of @leyyo/cloud-azure, a credential in .configure(...), or DefaultAzureCredential authenticate.`,
        },
      );
    }
    const canceled = Promise.withResolvers<never>();
    const onAbort = (): void => {
      canceled.reject(
        new BrokerUnavailableError({ connection: this.name, driver: this.tech, op: 'connect' }),
      );
    };
    signal?.addEventListener('abort', onAbort, { once: true });
    try {
      const probe = Promise.resolve().then(() => {
        signal?.throwIfAborted();
        return client.admin.topicExists(
          'leyyo-connection-check',
          signal === undefined ? undefined : { abortSignal: signal },
        );
      });
      await Promise.race([probe, canceled.promise]);
      signal?.throwIfAborted();
    } catch (e) {
      const cleanup = closing.quietly(() => client.messages.close(), {
        area: 'broker',
        tech: 'azure',
        what: 'opening client',
      });
      if (signal?.aborted) {
        throw new BrokerUnavailableError({
          connection: this.name,
          driver: this.tech,
          op: 'connect',
        });
      }
      await cleanup;
      throw e;
    } finally {
      signal?.removeEventListener('abort', onAbort);
    }
    this._client = client;
  }

  protected async disconnect(signal?: AbortSignal): Promise<void> {
    const client = this._client;
    this._client = undefined;
    const stops = Promise.allSettled(
      this._senders.clear().map((sender) => Promise.resolve().then(() => sender.close())),
    );
    if (signal === undefined) {
      await stops;
    } else if (!signal.aborted) {
      const expired = Promise.withResolvers<undefined>();
      const onAbort = (): void => {
        expired.resolve(undefined);
      };
      signal.addEventListener('abort', onAbort, { once: true });
      try {
        await Promise.race([stops, expired.promise]);
      } finally {
        signal.removeEventListener('abort', onAbort);
      }
    }
    await client?.messages.close();
  }

  /**
   * The health check's question: whether a topic exists, a call of the administration client, as
   * `open` asks; it reads no message and changes nothing.
   */
  protected override async pingServer(signal: AbortSignal): Promise<void> {
    await this._ready().admin.topicExists('leyyo-connection-check', { abortSignal: signal });
  }

  /**
   * A busy namespace or a used-up quota (`ServiceBusy`, `QuotaExceeded`, an HTTP 429 of the
   * administration client) is `BrokerQuotaError`, `ServiceTimeout` `BrokerTimeoutError`,
   * `MessageSizeExceeded` `BrokerMessageTooLargeError`, `UnauthorizedAccess` and an HTTP 401 or 403
   * of the administration client `BrokerAuthenticationError`. The rest is `BrokerUnavailableError`.
   */
  protected override errorClassOf(e: unknown): BrokerErrorClass | undefined {
    if (typeof e !== 'object' || e === null) {
      return undefined;
    }
    const { code, statusCode } = e as { readonly code?: unknown; readonly statusCode?: unknown };
    if (typeof code === 'string') {
      if (QUOTA_CODES.has(code)) {
        return BrokerQuotaError;
      }
      if (code === 'ServiceTimeout') {
        return BrokerTimeoutError;
      }
      if (code === 'MessageSizeExceeded') {
        return BrokerMessageTooLargeError;
      }
      if (code === AUTH_CODE) {
        return BrokerAuthenticationError;
      }
    }
    return statusCode === 429
      ? BrokerQuotaError
      : typeof statusCode === 'number' && AUTH_STATUSES.has(statusCode)
        ? BrokerAuthenticationError
        : undefined;
  }

  /** The library carries bytes: a value in a binary format goes as it is (broker-11). */
  override readonly canCarryBytes: boolean = true;

  protected async send(topic: string, messages: readonly WireMessage[]): Promise<void> {
    const sender = this._senderOf(topic);
    for (const m of messages) {
      await sender.sendMessages({
        body: wireValueTool.write(m.value),
        messageId: randomUUID(),
        contentType: m.headers['content-type'] ?? 'application/json',
        applicationProperties: {
          ...m.headers,
          ...(m.key === undefined ? {} : { [BROKER_KEY_HEADER]: m.key }),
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
      if (topic.endsWith(BROKER_DLQ_SUFFIX)) {
        // Without a subscription, a topic drops what it gets; the dead letters wait in this one.
        await this._subscribe(topic, DEAD_LETTERS, false);
      }
    }
  }

  protected async consume(options: WireConsumerOptions): Promise<WireConsumer> {
    const { admin } = this._ready();
    // A replay reads the subscription that keeps the dead letters of the .dlq topic.
    const subscription =
      options.isKept === true ? DEAD_LETTERS : BrokerAzure.subscriptionOf(options.group);
    for (const topic of options.topics) {
      await this._subscribe(topic, subscription, options.isBroadcast);
    }
    const abort = new AbortController();
    const workers = Math.max(1, this.resolved().concurrency ?? 1);
    let ended = 0;
    const start = () =>
      Promise.all(
        options.topics.flatMap((topic) =>
          Array.from({ length: this._hasSessions() ? workers : 1 }, () =>
            // Observed at once: a worker that ends with an error (its client went away under it) is
            // logged, never an unhandled rejection while the consumer runs.
            this._work(topic, subscription, options, abort.signal)
              .catch((e: unknown) => {
                log.error('a consumer stopped', e, { topic, group: options.group });
              })
              .finally(() => {
                ended++;
              }),
          ),
        ),
      );
    const outcome = options.activationOutcome;
    const done =
      outcome === undefined
        ? start()
        : this.whenActivated(outcome, abort.signal).then(async (active) => {
            if (active) {
              await start();
            }
          });
    return {
      // A worker ends only on a stop or a failure: one ended without a stop takes nothing.
      isRunning: () => ended === 0 || abort.signal.aborted,
      // One question per topic: the active messages of the group's subscription.
      lag: async (signal) => {
        const counts = await Promise.all(
          options.topics.map(
            async (t) =>
              (
                await admin.getSubscriptionRuntimeProperties(t, subscription, {
                  abortSignal: signal,
                })
              ).activeMessageCount,
          ),
        );
        return counts.reduce((a, b) => a + b, 0);
      },
      stop: async () => {
        abort.abort();
        await done;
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
      // The lock outlasts every try (`maxHandlingMs`) of every message of a batch, so Service Bus
      // never gives one to another consumer while the tries in the process go on. A session is
      // renewed from its start: it is let go after `LOCK_RENEWAL_MS` (`_drain`).
      maxAutoLockRenewalDurationInMs:
        LOCK_RENEWAL_MS + BATCH * (options.maxHandlingMs ?? 0) + LOCK_MARGIN_MS,
      skipParsingBodyAsJson: true,
    };
    let plain: ServiceBusReceiver | undefined;
    // Failures in a row: the wait before the next try grows with them.
    let failures = 0;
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
            failures++;
            this._failed(next.error, topic, options.group);
            await this._resubscribe(next.error, topic, subscription, options);
            await this.wait(this.retryDelayOf(failures), signal);
          }
          continue;
        }
        const receiver = next.receiver;
        if (receiver === undefined) {
          return;
        }
        try {
          await this._drain(receiver, topic, options, isStopped);
          if (failures > 0) {
            failures = 0;
            connections.find('broker', this.name)?.report();
          }
        } catch (e) {
          // A receive that fails must not end the worker: it waits and tries again.
          if (isStopped()) {
            return;
          }
          failures++;
          this._failed(e, topic, options.group);
          await this._resubscribe(e, topic, subscription, options);
          if (receiver === plain) {
            // A new receiver on the next try; the broken one may not recover.
            plain = undefined;
            await receiver.close().catch(() => undefined);
          }
          await this.wait(this.retryDelayOf(failures), signal);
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
   * Creates the subscription again when a receive failed because it is gone: a broadcast one is
   * deleted by Service Bus after `autoDeleteOnIdle` (5 minutes), so an instance cut off longer
   * comes back to none; one deleted by hand alike.
   */
  private async _resubscribe(
    e: unknown,
    topic: string,
    subscription: string,
    options: WireConsumerOptions,
  ): Promise<void> {
    if ((e as { code?: unknown } | undefined)?.code !== 'MessagingEntityNotFound') {
      return;
    }
    try {
      await this._subscribe(topic, subscription, options.isBroadcast);
      log.warn('the subscription of a consumer was gone; it is created again', {
        topic,
        group: options.group,
      });
    } catch (again) {
      log.error('the subscription of a consumer could not be created again', again, {
        topic,
        group: options.group,
      });
    }
  }

  /**
   * Logs a failed receive and reports it to the connection: only a `BrokerUnavailableError` marks
   * the broker down, a busy namespace (`BrokerQuotaError`) or a timeout does not.
   */
  private _failed(e: unknown, topic: string, group: string): void {
    const error = this.mapError(e, 'receive');
    log.error('receiving failed; trying again', error, { topic, group });
    connections.find('broker', this.name)?.report(error);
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

  /**
   * Handles the messages of a receiver until it has none for a moment, a message fails, or the
   * consumer stops (then at the next message of the batch, the rest given back). A session is left
   * after `LOCK_RENEWAL_MS` too, before the library stops renewing its lock: it is taken again.
   */
  private async _drain(
    receiver: ServiceBusReceiver,
    topic: string,
    options: WireConsumerOptions,
    isStopped: () => boolean,
  ): Promise<void> {
    const leaveAt = this._hasSessions() ? Date.now() + LOCK_RENEWAL_MS : Infinity;
    const session = this._hasSessions()
      ? this._lockOf(
          () => (receiver as ServiceBusSessionReceiver).sessionLockedUntilUtc,
          () => receiver.isClosed,
        )
      : undefined;
    while (!isStopped() && Date.now() < leaveAt) {
      const batch = await receiver.receiveMessages(BATCH, { maxWaitTimeInMs: IDLE_MS });
      if (batch.length === 0) {
        return;
      }
      const locks = batch.map((m) => session ?? this._lockOf(() => m.lockedUntilUtc));
      // A message whose lock is lost is another consumer's: nothing is settled for it.
      const giveBack = (from: number): Promise<unknown> =>
        Promise.allSettled(
          batch
            .slice(from)
            .filter((_m, index) => locks[from + index]?.() !== true)
            .map((m) => receiver.abandonMessage(m)),
        );
      for (const [index, message] of batch.entries()) {
        if (isStopped()) {
          // A consumer that stops handles no further message of the batch: the rest is given
          // back at once, so the stop never waits for them.
          await giveBack(index);
          return;
        }
        const isLost = locks[index] ?? ((): boolean => false);
        if (!(await this._handleOne(receiver, topic, message, options, isLost))) {
          // The rest come again after the failed one, so the order holds.
          await giveBack(index + 1);
          return;
        }
      }
    }
  }

  /**
   * Whether a lock is lost. The library renews it 10 seconds before its end (earlier for a short
   * one) and tells no failure, so a lock at its end was not renewed; a session whose link closed is
   * given to another consumer too. Service Bus locks for 5 seconds at least, so a lock that is given
   * with less than `LOCK_TOLD_MS` left only shows a clock ahead of the server's: its end then tells
   * nothing.
   */
  private _lockOf(
    lockedUntil: () => Date | undefined,
    isClosed: () => boolean = () => false,
  ): () => boolean {
    const leftMs = (): number => (lockedUntil()?.getTime() ?? Infinity) - Date.now();
    const isTold = leftMs() > LOCK_TOLD_MS;
    return () => isClosed() || (isTold && leftMs() <= LOCK_LOOK_MS);
  }

  /**
   * Hands one message to the base; completes it when handled, or gives it back. When its lock is
   * lost meanwhile, another consumer gets the message: `leaseLost` aborts, so the base stops the
   * handler (fencing), and nothing is settled.
   */
  private async _handleOne(
    receiver: ServiceBusReceiver,
    topic: string,
    message: ServiceBusReceivedMessage,
    options: WireConsumerOptions,
    isLost: () => boolean,
  ): Promise<boolean> {
    const lease = new AbortController();
    const look = (): boolean => {
      if (!lease.signal.aborted && isLost()) {
        log.warn('the lock of a message is lost; its handler is stopped', {
          topic,
          group: options.group,
        });
        lease.abort(
          new BrokerUnavailableError({
            connection: this.name,
            driver: this.tech,
            op: 'renew-lock',
          }),
        );
      }
      return lease.signal.aborted;
    };
    look();
    // A plain timer on purpose (CONTRIBUTING, backgroundWork): the lease lives inside this one
    // message's handler.
    const looking = setInterval(look, LOCK_LOOK_MS);
    const headers: Record<string, string> = {};
    let key: string | undefined;
    for (const [name, value] of Object.entries(message.applicationProperties ?? {})) {
      if (typeof value !== 'string') {
        continue;
      }
      if (name === BROKER_KEY_HEADER) {
        key = value;
      } else {
        headers[name] = value;
      }
    }
    const body = message.body as unknown;
    try {
      await options.onMessage(topic, {
        leaseLost: lease.signal,
        ...(key === undefined ? {} : { key }),
        value: Buffer.isBuffer(body) ? wireValueTool.read(body) : String(body),
        headers,
        ...(message.messageId === undefined ? {} : { messageId: String(message.messageId) }),
        // Service Bus counts the deliveries before this one (locks that ran out, abandons).
        ...(message.deliveryCount === undefined
          ? {}
          : { deliveryCount: message.deliveryCount + 1 }),
      });
    } catch {
      // The base logged why (`onMessage`); the error is not logged twice.
      log.debug('a message comes again', { topic, group: options.group });
      if (!look()) {
        await receiver.abandonMessage(message).catch(() => undefined);
      }
      return false;
    } finally {
      clearInterval(looking);
    }
    if (look()) {
      return false;
    }
    try {
      await receiver.completeMessage(message);
      return true;
    } catch (e) {
      log.warn('a handled message could not be completed; it comes again', e, {
        topic,
        group: options.group,
      });
      if (!LOST_CODES.has((e as { code?: unknown } | null)?.code)) {
        await receiver.abandonMessage(message).catch(() => undefined);
      }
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
    return this.resolved().sessions ?? true;
  }

  private _ready(): AzureServiceBusClient {
    return this.requireOpen(this._client, 'Service Bus clients');
  }
}
