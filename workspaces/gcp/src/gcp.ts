import { closing, connections, logger, transportPolicy } from '@leyyo/core';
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
  ClientConfig,
  CreateSubscriptionOptions,
  Message,
  PubSub,
  Subscription,
  Topic,
} from '@google-cloud/pubsub';
import { gcpCredentials } from '@leyyo/cloud-gcp';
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

const MAX_NAME = 255;
/** gRPC `ALREADY_EXISTS`: creating a topic or a subscription that is there. */
const ALREADY_EXISTS = 6;
/** Unread messages and dead letters are kept as long as Pub/Sub allows: 7 days. */
const RETENTION_SECONDS = 7 * 24 * 3600;
/** A broadcast subscription of an instance that is gone is removed after a day, the least allowed. */
const BROADCAST_TTL_SECONDS = 24 * 3600;
const ACK_DEADLINE_SECONDS = 60;
/** How long the library extends the deadline of a message by default: 60 minutes. */
const MAX_EXTENSION_MS = 60 * 60_000;
/** Time beyond the tries of a message for its dead letter's publish and its acknowledgement. */
const EXTENSION_MARGIN_MS = 60_000;

const log = logger.named('leyyo.broker.BrokerGcp');

/** The gRPC status of a call that ran out of time (`DEADLINE_EXCEEDED`). */
const DEADLINE_EXCEEDED = 4;
/** The gRPC status of a quota or a flow limit (`RESOURCE_EXHAUSTED`). */
const RESOURCE_EXHAUSTED = 8;
/** The gRPC status of a refused request (`INVALID_ARGUMENT`), a message too large among them. */
const INVALID_ARGUMENT = 3;
/** The gRPC codes of refused credentials or a grant: `PERMISSION_DENIED` (7), `UNAUTHENTICATED` (16). */
const AUTH_CODES = new Set([7, 16]);
/** The text of Pub/Sub when it refuses a message or a request as too large. */
const TOO_LARGE_TEXT = /too large|size exceeds|exceeds the (maximum|limit)/i;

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
  /** The publishers of the topics (`maxTopics` of them); an evicted one is flushed. */
  private readonly _topics: BrokerTopicCache<Topic> = this.topicCache('publishers', (topic) =>
    topic.flush(),
  );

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
    // Options given in code are checked at attach; a config section when it is read.
    if ('options' in settings) {
      this._checkTransport(settings.options);
    }
  }

  /**
   * The options of the config, checked by the transport policy when they are read.
   * @throws {DeveloperError} `leyyo.core.transport.refused`, `leyyo.core.transport.no-reason`.
   */
  protected override toOptions(values: BrokerGcpOptions): BrokerGcpOptions {
    this._checkTransport(values);
    return values;
  }

  /**
   * Reports the client to the transport policy of `@leyyo/core` (common-1660), as the library
   * decides: the `emulatorHost` of the options (emulator mode), else an `apiEndpoint` of
   * `.native(...)`, which is the emulator in plain text unless it ends with `.googleapis.com`, a
   * `universeDomain` is given or `emulatorMode` is `false` (and always with `emulatorMode: true`).
   * The emulator goes to loopback only, unless the broker has an exception (`insecure`). Without
   * an endpoint the client goes to Google over TLS and nothing is reported. The library also reads
   * `PUBSUB_EMULATOR_HOST` itself when no endpoint is given; the config reads it as an alias of
   * `BROKER_GCP_EMULATOR_HOST`, so it is checked when the options come from the config.
   * @throws {DeveloperError} `leyyo.core.transport.refused`, `leyyo.core.transport.no-reason`.
   */
  private _checkTransport(options: BrokerGcpOptions): void {
    const native = this._library;
    const endpoint = options.emulatorHost ?? native.apiEndpoint;
    if (endpoint === undefined || endpoint.trim() === '') {
      return;
    }
    const servicePath = endpoint
      .trim()
      .replace(/^https?:\/\//, '')
      .replace(/(?<!\/)\/+$/, '')
      .split(':')[0];
    const isEmulator =
      options.emulatorHost !== undefined ||
      native.emulatorMode === true ||
      (native.emulatorMode !== false &&
        servicePath?.endsWith('.googleapis.com') !== true &&
        native.universeDomain === undefined);
    transportPolicy.check({
      kind: 'gcp-pubsub',
      name: this.name,
      address: endpoint,
      tls: isEmulator ? 'none' : 'verified',
      // The emulator takes no credentials.
      hasCredentials: !isEmulator,
      insecure: options.insecure,
      setting: 'BROKER_GCP_EMULATOR_HOST (or PUBSUB_EMULATOR_HOST), or BROKER_GCP_INSECURE_REASON',
    });
  }

  /** The subscription of a group on a topic: `<group>--<topic>`; a long one ends with a hash. */
  static subscriptionOf(group: string, topic: string): string {
    const name = `${group}--${topic}`;
    return BrokerGcp.hashedNameOf(name, MAX_NAME, '-');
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
   * win over those of `.native(...)`. The credentials of `.native(...)` win; else, when the
   * options name a source, the `authClient` of `@leyyo/cloud-gcp`; else Application Default
   * Credentials. The emulator takes none.
   * @throws {ConfigLoadError} when the config of the broker is wrong.
   * @throws {DeveloperError} `leyyo.cloud.gcp.invalid-credentials` for a credentials JSON that is
   * not an object.
   */
  protected async open(signal?: AbortSignal): Promise<void> {
    if (this._client !== undefined) {
      return;
    }
    if (signal === undefined) {
      await this._open();
      return;
    }
    signal.throwIfAborted();
    const canceled = Promise.withResolvers<never>();
    const onAbort = (): void => {
      canceled.reject(
        new BrokerUnavailableError({ connection: this.name, driver: this.tech, op: 'connect' }),
      );
    };
    signal.addEventListener('abort', onAbort, { once: true });
    try {
      await Promise.race([this._open(signal), canceled.promise]);
    } finally {
      signal.removeEventListener('abort', onAbort);
    }
  }

  private async _open(signal?: AbortSignal): Promise<void> {
    const options = this.resolved();
    const { projectId, emulatorHost } = options;
    this.warnOverridden({ projectId, apiEndpoint: emulatorHost }, this._library);
    // Read by name: the library deprecates `credentials` and `keyFilename`, but a caller may give them.
    const hasNativeAuth = ['authClient', 'credentials', 'keyFilename'].some(
      (key) => (this._library as Record<string, unknown>)[key] !== undefined,
    );
    const authClient =
      emulatorHost === undefined && !hasNativeAuth && gcpCredentials.hasSource(options)
        ? // google-gax wraps any auth client in a GoogleAuth of its own. Its type lists the concrete
          // clients of its own copy of google-auth-library, which may be another copy than ours.
          ((await (
            await gcpCredentials.authOf(options)
          ).getClient()) as unknown as BrokerGcpNative['authClient'])
        : undefined;
    // Loaded on the first open: an application whose broker never opens never loads it.
    const { PubSub } = await import('@google-cloud/pubsub');
    signal?.throwIfAborted();
    const client = new PubSub({
      ...this._library,
      ...(authClient === undefined ? {} : { authClient }),
      ...(projectId === undefined ? {} : { projectId }),
      ...(emulatorHost === undefined ? {} : { apiEndpoint: emulatorHost, emulatorMode: true }),
    });
    let cleanup: Promise<void> | undefined;
    const close = (): Promise<void> => {
      cleanup ??= closing.quietly(() => client.close(), {
        area: 'broker',
        tech: 'gcp',
        what: 'opening client',
      });
      return cleanup;
    };
    const onAbort = (): void => {
      void close();
    };
    signal?.addEventListener('abort', onAbort, { once: true });
    try {
      await client.getTopics({
        pageSize: 1,
        autoPaginate: false,
        ...(signal === undefined ? {} : { gaxOpts: { signal } }),
      });
      signal?.throwIfAborted();
      this._client = client;
    } catch (e) {
      await close();
      throw e;
    } finally {
      signal?.removeEventListener('abort', onAbort);
    }
  }

  protected async disconnect(signal?: AbortSignal): Promise<void> {
    const client = this._client;
    this._client = undefined;
    const flushing = Promise.allSettled(
      this._topics.clear().map((topic) => Promise.resolve().then(() => topic.flush())),
    );
    if (signal === undefined) {
      await flushing;
    } else if (!signal.aborted) {
      const expired = Promise.withResolvers<undefined>();
      const onAbort = (): void => {
        expired.resolve(undefined);
      };
      signal.addEventListener('abort', onAbort, { once: true });
      try {
        await Promise.race([flushing, expired.promise]);
      } finally {
        signal.removeEventListener('abort', onAbort);
      }
    }
    await client?.close();
  }

  /**
   * `RESOURCE_EXHAUSTED` (a quota, the publisher's flow limit) is `BrokerQuotaError`,
   * `DEADLINE_EXCEEDED` `BrokerTimeoutError`, an `INVALID_ARGUMENT` for a message too large
   * `BrokerMessageTooLargeError`, `PERMISSION_DENIED` and `UNAUTHENTICATED`
   * `BrokerAuthenticationError`. The rest is `BrokerUnavailableError`.
   */
  protected override errorClassOf(e: unknown): BrokerErrorClass | undefined {
    if (typeof e !== 'object' || e === null) {
      return undefined;
    }
    const { code, message } = e as { readonly code?: unknown; readonly message?: unknown };
    return typeof code === 'number' && AUTH_CODES.has(code)
      ? BrokerAuthenticationError
      : code === RESOURCE_EXHAUSTED
        ? BrokerQuotaError
        : code === DEADLINE_EXCEEDED
          ? BrokerTimeoutError
          : code === INVALID_ARGUMENT && typeof message === 'string' && TOO_LARGE_TEXT.test(message)
            ? BrokerMessageTooLargeError
            : undefined;
  }

  /** The health check's question: one topic of the project, as `open` asks. */
  protected override async pingServer(): Promise<void> {
    await this._ready().getTopics({ pageSize: 1, autoPaginate: false });
  }

  /** The library carries bytes: a value in a binary format goes as it is (broker-11). */
  override readonly canCarryBytes: boolean = true;

  protected async send(topic: string, messages: readonly WireMessage[]): Promise<void> {
    const target = this._topicOf(topic);
    const isOrdered = this._isOrdered();
    for (const m of messages) {
      const orderingKey = m.key ?? topic;
      try {
        await target.publishMessage({
          data: wireValueTool.write(m.value),
          attributes: {
            ...m.headers,
            ...(m.key === undefined ? {} : { [BROKER_KEY_HEADER]: m.key }),
          },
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
      if (topic.endsWith(BROKER_DLQ_SUFFIX)) {
        // Without a subscription, Pub/Sub drops what it gets; the dead letters wait in this one.
        await this._subscribe(topic, topic, false);
      }
    }
  }

  protected async consume(options: WireConsumerOptions): Promise<WireConsumer> {
    const client = this._ready();
    // Loaded already: the broker opened before it consumes.
    const { Duration } = await import('@google-cloud/pubsub');
    // A replay reads the subscription that keeps the dead letters of the .dlq topic.
    const names = options.topics.map((t) =>
      options.isKept === true ? t : BrokerGcp.subscriptionOf(options.group, t),
    );
    for (const [index, topic] of options.topics.entries()) {
      await this._subscribe(names[index] ?? '', topic, options.isBroadcast);
    }
    const subscriptions = names.map((name) =>
      client.subscription(name, {
        // Every message the stream brings is handed over at once and waits in the chain, never in
        // the library: a message the library holds back for its flow control is never handed over
        // once the subscription closes, yet stays leased, so a close that waits for the messages
        // in hand (`WAIT`) waited for it until `maxExtensionTime` (broker-326). `maxMessages`
        // still asks the server for no more than this many at a time.
        flowControl: { maxMessages: this.resolved().concurrency ?? 1, allowExcessMessages: true },
        // The deadline is extended past every try of a message (`maxHandlingMs`), so Pub/Sub never
        // gives it to another consumer while the tries in the process go on.
        maxExtensionTime: Duration.from({
          milliseconds: Math.max(
            MAX_EXTENSION_MS,
            (options.maxHandlingMs ?? 0) + EXTENSION_MARGIN_MS,
          ),
        }),
        // A stop lets the messages in hand finish and be acknowledged; the library's default
        // (NACK) would hand them to another consumer while they are still being handled.
        closeOptions: { behavior: 'WAIT' },
      }),
    );
    const stopping = new AbortController();
    const listen = () =>
      subscriptions.map((s, index) =>
        this._listen(s, names[index] ?? '', options.topics[index] ?? '', options, stopping.signal),
      );
    const outcome = options.activationOutcome;
    let failed = false;
    const chains =
      outcome === undefined
        ? Promise.resolve(listen())
        : this.whenActivated(outcome, stopping.signal)
            .then((active) => (active ? listen() : []))
            .catch((error: unknown) => {
              failed = true;
              log.error('the prepared subscriber did not start', error, { group: options.group });
              return [];
            });
    return {
      isRunning: () => !failed,
      stop: async () => {
        // A close from here on is the stop's own: no subscription opens again.
        stopping.abort();
        // The stream stops at once; the close waits until the messages in hand are acknowledged.
        await Promise.all(subscriptions.map((s) => s.close()));
        await Promise.all((await chains).map((c) => c.drain()));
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
   *
   * The library closes a subscription for good when its stream ends with a status it does not
   * retry (`NOT_FOUND` once the subscription was deleted or a broadcast one expired,
   * `PERMISSION_DENIED`, `UNAUTHENTICATED`). Until stopped, a closed one is reported down,
   * created again when missing and opened again, with a growing wait.
   */
  private _listen(
    subscription: Subscription,
    name: string,
    topic: string,
    options: WireConsumerOptions,
    stopping: AbortSignal,
  ): { readonly drain: () => Promise<void> } {
    let chain = Promise.resolve();
    let reopening: Promise<void> | undefined;
    let lastError: unknown;
    // Closes in a row without a message between them: the wait before the next open grows.
    // `inChain`: the messages handled or waiting in the chain.
    const state = { failures: 0, inChain: 0 };
    subscription.on('message', (message: Message) => {
      state.failures = 0;
      // A message that cannot be settled (the stream closed under its ack) is logged; the chain
      // goes on with the next one and never rejects unobserved.
      // A message that comes while another one is handled waits for it in the chain.
      const isWaiting = state.inChain > 0;
      state.inChain++;
      chain = chain
        .then(() => {
          if (isWaiting && stopping.aborted) {
            // A stopped consumer begins no message that waited behind another: it is given back
            // at once, so the stop never waits for it; the one in hand still finishes.
            message.nack();
            return undefined;
          }
          return this._handleOne(topic, message, options);
        })
        .finally(() => {
          state.inChain--;
        })
        .catch((e: unknown) => {
          log.error('a message could not be settled', e, { topic, group: options.group });
        });
    });
    subscription.on('error', (e: unknown) => {
      lastError = e;
      log.error('a subscription failed', e, { topic, group: options.group });
    });
    subscription.on('close', () => {
      if (stopping.aborted || reopening !== undefined) {
        return;
      }
      const error =
        lastError === undefined
          ? new BrokerUnavailableError({ connection: this.name, driver: this.tech, op: 'receive' })
          : this.mapError(lastError, 'receive');
      lastError = undefined;
      log.error('a subscription closed; opening it again', error, {
        topic,
        group: options.group,
        subscription: name,
      });
      connections.find('broker', this.name)?.report(error);
      reopening = this._reopen(subscription, name, topic, options, state, stopping).finally(() => {
        reopening = undefined;
      });
    });
    return {
      drain: async () => {
        await reopening;
        await chain;
      },
    };
  }

  /**
   * Creates a closed subscription again when it is missing (a broadcast one with its expiry) and
   * opens it, after a wait that grows with the closes in a row; until it works or it is stopped.
   */
  private async _reopen(
    subscription: Subscription,
    name: string,
    topic: string,
    options: WireConsumerOptions,
    state: { failures: number },
    stopping: AbortSignal,
  ): Promise<void> {
    // A function, so the compiler does not take the state before an await for the one after it.
    const isStopped = (): boolean => stopping.aborted;
    for (;;) {
      state.failures++;
      await this.wait(this.retryDelayOf(state.failures), stopping);
      if (isStopped()) {
        return;
      }
      if (!this.isConnected) {
        continue;
      }
      try {
        await this._subscribe(name, topic, options.isBroadcast);
        if (isStopped()) {
          return;
        }
        subscription.open();
        connections.find('broker', this.name)?.report();
        log.info('a subscription opened again', {
          topic,
          group: options.group,
          subscription: name,
        });
        return;
      } catch (e) {
        log.warn('a subscription could not open again; trying later', e, {
          topic,
          group: options.group,
          subscription: name,
        });
      }
    }
  }

  private async _handleOne(
    topic: string,
    message: Message,
    options: WireConsumerOptions,
  ): Promise<void> {
    const { [BROKER_KEY_HEADER]: key, ...headers } = message.attributes;
    try {
      await options.onMessage(topic, {
        ...(key === undefined ? {} : { key }),
        value: wireValueTool.read(message.data),
        headers,
        messageId: message.id,
        // Counted by the server only for a subscription with a dead-letter policy; 0 otherwise.
        ...(message.deliveryAttempt > 0 ? { deliveryCount: message.deliveryAttempt } : {}),
      });
      message.ack();
    } catch {
      // The base logged why (`onMessage`); the error is not logged twice.
      log.debug('a message comes again', { topic, group: options.group });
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
    return this.requireOpen(this._client, 'Pub/Sub client');
  }
}
