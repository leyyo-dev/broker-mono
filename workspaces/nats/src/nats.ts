import { randomUUID } from 'node:crypto';
import {
  connections,
  DeveloperError,
  logger,
  systemInfo,
  transportPolicy,
  type TransportTls,
} from '@leyyo/core';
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
  type WireConsumer,
  type WireConsumerOptions,
  wireValueTool,
  type WireDeadLetter,
  type WireDeadLetters,
  type WireMessage,
} from '@leyyo/broker';
import type { MsgHdrs, NatsConnection, NodeConnectionOptions } from '@nats-io/transport-node';
import type {
  ConsumerConfig,
  ConsumerMessages,
  JetStreamClient,
  JetStreamManager,
  JsMsg,
  StreamConfig,
} from '@nats-io/jetstream';
import { BrokerNatsConfig, type BrokerNatsOptions } from './config/nats.config.ts';
import { natsCall } from './nats-call.ctx.ts';
import { natsLibrary } from './nats-library.ts';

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
  /**
   * The messages of the stream not yet done by the group: `num_pending` and `num_ack_pending` of
   * the consumer's info.
   */
  readonly lag: () => Promise<number>;
}

/** A partial stream config with its name. */
type WithName<T extends { name: string }> = Partial<T> & Pick<T, 'name'>;

/** One run of a consumer's loop, on one connection. */
interface StreamRun {
  readonly messages: Promise<ConsumerMessages | undefined>;
  /** Ends when the loop ends: stopped, or its connection or consumer went away. */
  readonly done: Promise<void>;
  readonly stream: string;
  readonly name: string;
  /** Aborted when the run stops: a message that waits for a free slot is given back unhandled. */
  readonly stopping: AbortController;
}

const ID_HEADER = 'Nats-Msg-Id';
/** Broadcast consumers of an instance that is gone are removed by the server after this. */
const BROADCAST_INACTIVE_MS = 5 * 60_000;
/** How long the streams of Leyyo's own topics (`leyyo.*`, the hook transport) keep a message. */
const LEYYO_MAX_AGE_MS = 24 * 3600_000;
/** A command of Leyyo that carries data to keep, and its dead letters: `leyyo.i18n.put-resource`. */
const LEYYO_PUT = /^leyyo\.(?:[a-z0-9-]+\.)+put-[a-z0-9-]+(?:\.dlq)?$/;
/** How long the streams of the answers of hook requests (`leyyo.*.reply`) keep one. */
const REPLY_MAX_AGE_MS = 3600_000;
/** How long the streams of the application's topics keep a message by default (`streamMaxAgeMs`). */
const STREAM_MAX_AGE_MS = 7 * 24 * 3600_000;
/** How long the streams of dead letters (`<topic>.dlq`) keep one by default (`dlqMaxAgeMs`). */
const DLQ_MAX_AGE_MS = 14 * 24 * 3600_000;
/** The longest age a stream may be given: a year. */
const MAX_STREAM_AGE_MS = 365 * 24 * 3600_000;
/**
 * How often the client pings the server, and how many pings may stay unanswered before it drops
 * the connection and reconnects: a half-open connection is found in about 40 s instead of the
 * library's 4 to 6 minutes (2 minutes x 2), while publishes on it time out. `.native(...)` wins.
 */
const PING_INTERVAL_MS = 20_000;
const MAX_PING_OUT = 2;

const log = logger.named('leyyo.broker.BrokerNats');

/**
 * The `err_code`s of JetStream for a limit of the server or of the account: insufficient resources
 * (10023), the most streams (10026) or consumers (10027), memory (10028) or storage (10047) used up.
 */
const QUOTA_CODES = new Set([10023, 10026, 10027, 10028, 10047]);
/** The `err_code` of JetStream for a message over the stream's `max_msg_size` (10054). */
const TOO_LARGE_CODE = 10054;
/** The names of the client's errors for refused credentials or a subject the user may not use. */
const AUTH_NAMES = new Set([
  'AuthorizationError',
  'PermissionViolationError',
  'UserAuthenticationExpiredError',
]);
/** The text of JetStream when a stream that discards new messages is full. */
const FULL_TEXT = /maximum (messages|bytes|messages per subject) exceeded/i;

/**
 * A broker on NATS JetStream through the official nats.js client:
 * `BrokerNats.create().configure(BROKER_NATS_CONFIG).attach()` reads `BROKER_NATS_*`,
 * `.configure({ servers: ['localhost:4222'] })` takes the options.
 *
 * A topic is the subject of a stream of its own (the topic with `_` for its dots, kept on disk); a
 * consumer group is a durable pull consumer of that stream, so every group gets every message and
 * the instances of a group share them. A broadcast group gets a consumer of its own that the server
 * removes when its instance is gone. `<topic>.dlq` is a stream too, so dead letters are kept.
 * The streams of Leyyo's own topics keep a message a day (`leyyo.*`), the answers of hook requests
 * an hour (`leyyo.*.reply`); those of the application seven days (`streamMaxAgeMs`), their dead
 * letters fourteen (`dlqMaxAgeMs`), and at most `streamMaxBytes` each when given.
 *
 * The client reconnects without end (`maxReconnectAttempts: -1`) and pings the server every 20 s,
 * dropping a connection after 2 unanswered pings (`pingInterval`, `maxPingOut`), unless
 * `.native(...)` says otherwise. When the connection closes for good anyway (e.g. its credentials
 * were refused), the broker reports it down (its health check fails), opens a new one with a
 * growing wait, and the consumers start again on it; a consumer whose loop ends otherwise starts
 * again the same way.
 */
export class BrokerNats extends BrokerBase<NatsClient, BrokerNatsOptions> {
  private readonly _library: BrokerNatsNative;
  private _connected: Connected | undefined;
  /** Whether the open connection lost its server and reconnects. */
  private _isAway = false;
  /** The open under way, so two callers never build two connections. */
  private _opening: Promise<void> | undefined;
  /** Aborted by `disconnect`: ends the reconnecting and the restarts of the consumers. */
  private _closing = new AbortController();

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
    // Options given in code are checked at attach; a config section when it is read.
    if ('options' in settings) {
      this._checkTransport(settings.options);
    }
  }

  /**
   * The options of the config, checked by the transport policy when they are read.
   * @throws {DeveloperError} `leyyo.core.transport.refused`, `leyyo.core.transport.no-reason`.
   */
  protected override toOptions(values: BrokerNatsOptions): BrokerNatsOptions {
    this._checkTransport(values);
    return values;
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
  protected open(signal?: AbortSignal): Promise<void> {
    if (this._connected !== undefined) {
      return Promise.resolve();
    }
    if (this._opening !== undefined) {
      return this._opening;
    }
    if (this._closing.signal.aborted) {
      this._closing = new AbortController();
    }
    const openingSignal =
      signal === undefined ? this._closing.signal : AbortSignal.any([signal, this._closing.signal]);
    this._opening = this._open(openingSignal).finally(() => {
      this._opening = undefined;
    });
    return this._opening;
  }

  private async _open(signal: AbortSignal): Promise<void> {
    signal.throwIfAborted();
    const { servers, user, password, token } = this.resolved();
    if (servers.length === 0) {
      throw new DeveloperError('leyyo.broker.nats.missing-servers', 'Give at least one server', {
        connection: this.name,
        driver: this.tech,
        hint: 'The NATS client needs at least one server address to connect to.',
        fix: `Set BROKER_NATS_SERVERS=h1:4222;h2:4222 (BROKER_NATS_<NAME>_SERVERS for "${this.name}"), or .configure({ servers: ['localhost:4222'] }).`,
      });
    }
    const own = { servers, user, pass: password, token };
    this.warnOverridden(own, this._library);
    // Loaded on the first open: an application whose broker never opens never loads them.
    const { connect } = await natsLibrary.transport();
    const { jetstream, jetstreamManager } = await natsLibrary.jetstream();
    signal.throwIfAborted();
    const client = await connect(this._connectOptions());
    let closing: Promise<void> | undefined;
    const close = (): Promise<void> => {
      closing ??= client.close();
      return closing;
    };
    const onAbort = (): void => {
      void close().catch((e: unknown) => {
        log.warn('an opening NATS client failed to close', e, { broker: this.name });
      });
    };
    signal.addEventListener('abort', onAbort, { once: true });
    try {
      signal.throwIfAborted();
      const jsm = await jetstreamManager(client);
      signal.throwIfAborted();
      this._connected = { client, js: jetstream(client), jsm };
      this._isAway = false;
    } catch (e) {
      await close();
      if (signal.aborted) {
        throw new BrokerUnavailableError({
          connection: this.name,
          driver: this.tech,
          op: 'connect',
        });
      }
      throw e;
    } finally {
      signal.removeEventListener('abort', onAbort);
    }
    void client.closed().then((e) => {
      this._lost(client, e);
    });
    void this._watch(client).catch((e: unknown) => {
      log.error('the state of the connection is not followed any more', e, { broker: this.name });
    });
  }

  /**
   * Follows the connection while the client reconnects by itself (without end, by default): a lost
   * one marks the broker down, so an optional broker fails at once and the log says so; it is up
   * again once the client reconnected.
   */
  private async _watch(client: NatsClient): Promise<void> {
    for await (const status of client.status()) {
      if (this._connected?.client !== client) {
        return;
      }
      if (status.type === 'disconnect') {
        this._isAway = true;
        connections.find('broker', this.name)?.report(
          new BrokerUnavailableError({
            connection: this.name,
            driver: this.tech,
            op: 'connection',
          }),
        );
      } else if (status.type === 'reconnect') {
        this._isAway = false;
        connections.find('broker', this.name)?.report();
      }
    }
  }

  /**
   * The options of the connection: the defaults of the broker (reconnects without end, pings every
   * `PING_INTERVAL_MS`), then `.native(...)`, then the servers and the credentials of the config.
   */
  private _connectOptions(): NodeConnectionOptions {
    const { servers, user, password, token } = this.resolved();
    return {
      name: `${systemInfo.serviceName ?? 'leyyo'}.${this.name}`,
      // The library gives up after 10 tries by default; a broker of a service never does.
      maxReconnectAttempts: -1,
      pingInterval: PING_INTERVAL_MS,
      maxPingOut: MAX_PING_OUT,
      ...this._library,
      ...this._tlsOf(servers),
      servers: [...servers],
      ...(user === undefined ? {} : { user }),
      ...(password === undefined ? {} : { pass: password }),
      ...(token === undefined ? {} : { token }),
    };
  }

  /**
   * The `tls` of the connection: the one of `.native(...)`, else `{}` (TLS required, the
   * certificate verified) when a server is `tls://`. nats.js drops the scheme of a server, so
   * without it a `tls://` server would get TLS only when the server offers it.
   */
  private _tlsOf(servers: readonly string[]): Pick<BrokerNatsNative, 'tls'> {
    const own = this._library.tls;
    if (own !== undefined) {
      return { tls: own };
    }
    return servers.some((s) => /^tls:\/\//i.test(s.trim())) ? { tls: {} } : {};
  }

  /**
   * Reports every server to the transport policy of `@leyyo/core` (common-1660): off loopback the
   * connection goes with TLS and the certificate verified (a `tls://` server or the `tls` of
   * `.native(...)`; the user, password or token travel in the CONNECT of the protocol), unless it
   * has an exception (`insecure`). Without a `tls` the client upgrades only when the server offers
   * it, so that is reported as `opportunistic`; `tls: null` is plain text.
   * @throws {DeveloperError} `leyyo.core.transport.refused`, `leyyo.core.transport.no-reason`.
   */
  private _checkTransport(options: BrokerNatsOptions): void {
    const { tls: given } = this._tlsOf(options.servers);
    const tls: TransportTls =
      given === undefined
        ? 'opportunistic'
        : given === null
          ? 'none'
          : (given as { readonly rejectUnauthorized?: unknown }).rejectUnauthorized === false
            ? 'unverified'
            : 'verified';
    const native = this._library;
    const hasCredentials =
      options.user !== undefined ||
      options.password !== undefined ||
      options.token !== undefined ||
      native.user !== undefined ||
      native.pass !== undefined ||
      native.token !== undefined ||
      native.authenticator !== undefined;
    for (const server of options.servers) {
      transportPolicy.check({
        kind: 'nats',
        name: this.name,
        address: server,
        tls,
        hasCredentials,
        insecure: options.insecure,
        setting:
          'BROKER_NATS_SERVERS (tls://; a private CA: .native({ tls: { ca } })), or BROKER_NATS_INSECURE_REASON',
      });
    }
  }

  protected async disconnect(): Promise<void> {
    // What an open that is still running throws from `signal.throwIfAborted()`.
    this._closing.abort(
      new BrokerUnavailableError({ connection: this.name, driver: this.tech, op: 'connect' }),
    );
    const connected = this._connected;
    this._connected = undefined;
    if (connected !== undefined) {
      await connected.client.close();
    }
  }

  /**
   * The connection closed for good without `disconnect`: reports the broker down and opens a new
   * one, with a growing wait, until it opens or the broker closes.
   */
  private _lost(client: NatsClient, cause: unknown): void {
    if (this._connected?.client !== client) {
      return;
    }
    this._connected = undefined;
    const error =
      cause === undefined
        ? new BrokerUnavailableError({ connection: this.name, driver: this.tech, op: 'connection' })
        : BrokerUnavailableError.from(cause, {
            connection: this.name,
            driver: this.tech,
            op: 'connection',
          });
    log.error('the connection closed; opening a new one', error, { broker: this.name });
    connections.find('broker', this.name)?.report(error);
    const signal = this._closing.signal;
    const isClosing = (): boolean => signal.aborted;
    void (async () => {
      for (let failures = 1; !isClosing() && !this.isConnected; failures++) {
        await this.wait(this.retryDelayOf(failures), signal);
        if (isClosing()) {
          return;
        }
        try {
          await this.open(signal);
          if (isClosing()) {
            return;
          }
          connections.find('broker', this.name)?.report();
          log.info('the connection is open again', { broker: this.name });
        } catch (e) {
          log.warn('the connection could not open again; trying later', e, {
            broker: this.name,
          });
        }
      }
    })();
  }

  /** The health check's question: a PING to the server, answered with a PONG (`flush`). */
  protected override async pingServer(): Promise<void> {
    await this._ready().client.flush();
  }

  /**
   * Timeouts of the client are `BrokerTimeoutError`, or `BrokerUnavailableError` while it has no
   * server; a message over the server's `max_payload` or
   * the stream's `max_msg_size` `BrokerMessageTooLargeError`; a full stream or a used-up limit of
   * JetStream `BrokerQuotaError`; refused credentials and a subject the user may not use
   * `BrokerAuthenticationError`. The rest is `BrokerUnavailableError`.
   */
  protected override errorClassOf(e: unknown): BrokerErrorClass | undefined {
    if (!(e instanceof Error)) {
      return undefined;
    }
    if (e.name === 'TimeoutError') {
      return this._isAway ? BrokerUnavailableError : BrokerTimeoutError;
    }
    if (AUTH_NAMES.has(e.name)) {
      return BrokerAuthenticationError;
    }
    if (e.name === 'InvalidArgumentError' && e.message.includes('max_payload')) {
      return BrokerMessageTooLargeError;
    }
    if (e.name !== 'JetStreamApiError') {
      return undefined;
    }
    const code = (e as { code?: unknown }).code;
    return code === TOO_LARGE_CODE
      ? BrokerMessageTooLargeError
      : (typeof code === 'number' && QUOTA_CODES.has(code)) || FULL_TEXT.test(e.message)
        ? BrokerQuotaError
        : undefined;
  }

  /** The library carries bytes: a value in a binary format goes as it is (broker-11). */
  override readonly canCarryBytes: boolean = true;

  protected async send(topic: string, messages: readonly WireMessage[]): Promise<void> {
    const { js } = this._ready();
    const { headers: natsHeaders } = await natsLibrary.transport();
    for (const m of messages) {
      const headers = natsHeaders();
      for (const [name, value] of Object.entries(m.headers)) {
        headers.set(name, value);
      }
      if (m.key !== undefined) {
        headers.set(BROKER_KEY_HEADER, m.key);
      }
      await js.publish(topic, m.value, { msgID: randomUUID(), headers });
    }
  }

  /**
   * A stream answers one message by its sequence and deletes one, without its consumers: nothing
   * is taken, and a deleted letter never reaches the group of a replay. The group's
   * acknowledged floor tells what a replay moved already.
   */
  protected override readonly deadLetters: WireDeadLetters = {
    read: async (topic, group, cursor, limit) => {
      const { jsm } = this._ready();
      const stream = BrokerNats.streamOf(topic);
      let sequence = cursor === undefined ? await this._firstKept(stream, group) : Number(cursor);
      const letters: WireDeadLetter[] = [];
      while (letters.length < limit) {
        // The first message at the sequence or after it: the deleted ones are passed over.
        const query = { seq: sequence, next_by_subj: topic };
        const stored = await jsm.streams.getMessage(stream, query).catch((e: unknown) => {
          if (e instanceof Error && e.name === 'StreamNotFoundError') {
            // Nothing failed on the topic yet.
            return null;
          }
          throw e;
        });
        if (stored === null) {
          return { letters };
        }
        const { key, headers } = this._headersOf(stored.header);
        letters.push({
          position: String(stored.seq),
          message: {
            ...(key === undefined ? {} : { key }),
            value: wireValueTool.read(stored.data),
            headers,
          },
          storedAt: stored.time.toISOString(),
        });
        sequence = stored.seq + 1;
      }
      return { letters, next: String(sequence) };
    },
    remove: (topic, position) =>
      this._ready().jsm.streams.deleteMessage(BrokerNats.streamOf(topic), Number(position)),
  };

  /** The first sequence the group did not acknowledge; the first one of all without the group. */
  private async _firstKept(stream: string, group: string): Promise<number> {
    const info = await this._ready()
      .jsm.consumers.info(stream, this._durableOf(group))
      .catch((e: unknown) => {
        if (
          e instanceof Error &&
          (e.name === 'ConsumerNotFoundError' || e.name === 'StreamNotFoundError')
        ) {
          return undefined;
        }
        throw e;
      });
    return (info?.ack_floor.stream_seq ?? 0) + 1;
  }

  /** The durable name of a group: a dot is not allowed in it. */
  private _durableOf(group: string): string {
    return group.replaceAll('.', '_');
  }

  /** The headers of a message, with the key and the id the driver wrote taken out. */
  private _headersOf(from: MsgHdrs | undefined): {
    readonly headers: Record<string, string>;
    readonly key?: string;
    readonly messageId?: string;
  } {
    const headers: Record<string, string> = {};
    let key: string | undefined;
    let messageId: string | undefined;
    for (const name of from?.keys() ?? []) {
      const value = from?.get(name) ?? '';
      if (name === BROKER_KEY_HEADER) {
        key = value;
      } else if (name === ID_HEADER) {
        messageId = value;
      } else {
        headers[name] = value;
      }
    }
    return {
      headers,
      ...(key === undefined ? {} : { key }),
      ...(messageId === undefined ? {} : { messageId }),
    };
  }

  protected async createTopics(topics: readonly string[]): Promise<void> {
    const { jsm } = this._ready();
    const { nanos } = await natsLibrary.transport();
    const { StorageType } = await natsLibrary.jetstream();
    const own = this._streamLimits();
    for (const topic of topics) {
      const name = BrokerNats.streamOf(topic);
      const limits: Partial<StreamConfig> = {
        max_age: nanos(BrokerNats.maxAgeOf(topic, own)),
        // Leyyo's own streams are small and short-lived; the byte limit is the application's.
        ...(own.streamMaxBytes === undefined || topic.startsWith('leyyo.')
          ? {}
          : { max_bytes: own.streamMaxBytes }),
      };
      const settings: WithName<StreamConfig> = {
        name,
        subjects: [topic],
        storage: StorageType.File,
        ...limits,
      };
      try {
        // Adding a stream with the same settings again changes nothing.
        await jsm.streams.add(settings);
      } catch {
        // A stream made before it had these limits (or with others) gets them; any other error
        // fails the update too.
        await jsm.streams.update(name, limits);
      }
    }
  }

  /**
   * How long the stream of a topic keeps a message, in milliseconds: an hour for the answers of
   * hook requests (`leyyo.*.reply`), a day for Leyyo's other topics, `dlqMaxAgeMs` (14 days by
   * default) for dead letters and `streamMaxAgeMs` (7 days by default) for the other topics of the
   * application. A put command of Leyyo (`leyyo.i18n.put-resource`) and its dead letters are kept
   * as the application's: its data may be nowhere else.
   */
  static maxAgeOf(
    topic: string,
    own: Pick<BrokerNatsOptions, 'streamMaxAgeMs' | 'dlqMaxAgeMs'> = {},
  ): number {
    if (topic.startsWith('leyyo.') && !LEYYO_PUT.test(topic)) {
      return topic.endsWith('.reply') ? REPLY_MAX_AGE_MS : LEYYO_MAX_AGE_MS;
    }
    return topic.endsWith(BROKER_DLQ_SUFFIX)
      ? (own.dlqMaxAgeMs ?? DLQ_MAX_AGE_MS)
      : (own.streamMaxAgeMs ?? STREAM_MAX_AGE_MS);
  }

  /**
   * The limits of the application's streams, checked.
   * @throws {DeveloperError} `leyyo.broker.nats.invalid-stream-limits` for a value that is not a
   * whole number within its limits.
   */
  private _streamLimits(): Pick<
    BrokerNatsOptions,
    'streamMaxAgeMs' | 'dlqMaxAgeMs' | 'streamMaxBytes'
  > {
    const { streamMaxAgeMs, dlqMaxAgeMs, streamMaxBytes } = this.resolved();
    for (const [option, value, least, most] of [
      ['streamMaxAgeMs', streamMaxAgeMs, 60_000, MAX_STREAM_AGE_MS],
      ['dlqMaxAgeMs', dlqMaxAgeMs, 60_000, MAX_STREAM_AGE_MS],
      ['streamMaxBytes', streamMaxBytes, 1_048_576, Number.MAX_SAFE_INTEGER],
    ] as const) {
      if (value !== undefined && (!Number.isSafeInteger(value) || value < least || value > most)) {
        throw new DeveloperError(
          'leyyo.broker.nats.invalid-stream-limits',
          `${option} is an integer from ${String(least)} to ${String(most)}`,
          {
            connection: this.name,
            driver: this.tech,
            option,
            value,
            hint: 'The streams of the application keep a message for streamMaxAgeMs (dead letters for dlqMaxAgeMs) and at most streamMaxBytes each; without limits JetStream keeps every message until its storage is full.',
            fix: `Give ${option} as a whole number from ${String(least)} to ${String(most)}, e.g. .configure({ ..., streamMaxAgeMs: 604800000, dlqMaxAgeMs: 1209600000, streamMaxBytes: 1073741824 }), or leave it out for the default.`,
          },
        );
      }
    }
    return {
      ...(streamMaxAgeMs === undefined ? {} : { streamMaxAgeMs }),
      ...(dlqMaxAgeMs === undefined ? {} : { dlqMaxAgeMs }),
      ...(streamMaxBytes === undefined ? {} : { streamMaxBytes }),
    };
  }

  /**
   * Starts a loop per topic. When one cannot start, the loops already started are stopped before
   * the error is thrown, so a failed subscribe (tried again on every probe of an optional broker)
   * never leaves loops running that nothing could stop.
   */
  protected async consume(options: WireConsumerOptions): Promise<WireConsumer> {
    const started = await Promise.allSettled(
      options.topics.map((t) => this._consumeStream(t, options)),
    );
    const loops = started.flatMap((r) => (r.status === 'fulfilled' ? [r.value] : []));
    const failed = started.find((r) => r.status === 'rejected');
    if (failed !== undefined) {
      await Promise.allSettled(loops.map((l) => l.stop()));
      throw failed.reason;
    }
    return {
      // One question per topic: the info of the group's consumer on its stream.
      lag: async () => (await Promise.all(loops.map((l) => l.lag()))).reduce((a, b) => a + b, 0),
      stop: async () => {
        await Promise.all(loops.map((l) => l.stop()));
      },
    };
  }

  /**
   * Starts the loop of a group on the stream of a topic. A loop that ends while the consumer runs
   * (its connection closed, its consumer was removed) starts again, with a growing wait.
   */
  private async _consumeStream(topic: string, options: WireConsumerOptions): Promise<StreamLoop> {
    const stopping = new AbortController();
    let run = await this._startStream(topic, options);
    let restarting: Promise<void> | undefined;
    const watch = (current: StreamRun): void => {
      void current.done.then(() => {
        if (
          !current.stopping.signal.aborted &&
          !stopping.signal.aborted &&
          !this._closing.signal.aborted
        ) {
          // Observed at once: a restart that fails (a run stopped while it started could not
          // close) is logged, never an unhandled rejection that ends the process.
          restarting = this._restartStream(topic, options, stopping.signal)
            .then((next) => {
              if (next !== undefined) {
                run = next;
                watch(next);
              }
            })
            .catch((e: unknown) => {
              log.error('a consumer could not start again', e, { topic, group: options.group });
            });
        }
      });
    };
    watch(run);
    return {
      lag: async () => {
        const info = await this._ready().jsm.consumers.info(run.stream, run.name);
        // The ones pulled but not yet acknowledged wait too, as the uncommitted offsets of Kafka.
        return info.num_pending + info.num_ack_pending;
      },
      stop: async () => {
        stopping.abort();
        await restarting;
        await this._stopRun(run, options);
      },
    };
  }

  /** Starts a loop again once the connection is open; `undefined` when stopped meanwhile. */
  private async _restartStream(
    topic: string,
    options: WireConsumerOptions,
    signal: AbortSignal,
  ): Promise<StreamRun | undefined> {
    log.warn('a consumer ended; starting it again', { topic, group: options.group });
    const isStopped = (): boolean => signal.aborted || this._closing.signal.aborted;
    for (let failures = 1; ; failures++) {
      await this.wait(this.retryDelayOf(failures), signal);
      if (isStopped()) {
        return undefined;
      }
      if (!this.isConnected) {
        continue;
      }
      try {
        const run = await this._startStream(topic, options);
        if (isStopped()) {
          await this._stopRun(run, options);
          return undefined;
        }
        return run;
      } catch (e) {
        log.warn('a consumer could not start again; trying later', e, {
          topic,
          group: options.group,
        });
      }
    }
  }

  /** Stops one run of a loop; a broadcast consumer is removed with it. */
  private async _stopRun(run: StreamRun, options: WireConsumerOptions): Promise<void> {
    run.stopping.abort();
    const messages = await run.messages.catch(() => undefined);
    await messages?.close();
    await run.done;
    if (options.isBroadcast && this._connected !== undefined) {
      await this._connected.jsm.consumers.delete(run.stream, run.name).catch(() => false);
    }
  }

  /** Creates (or finds) the consumer of a group on the stream of a topic and starts reading it. */
  private async _startStream(topic: string, options: WireConsumerOptions): Promise<StreamRun> {
    const { js } = this._ready();
    const { AckPolicy, DeliverPolicy } = await natsLibrary.jetstream();
    const { nanos } = await natsLibrary.transport();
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
        : { durable_name: this._durableOf(options.group) }),
    };
    const name = await this._ensureConsumer(stream, settings);
    const consumer = await js.consumers.get(stream, name);
    const concurrency = Math.max(1, this.resolved().concurrency ?? 1);
    // One message is pulled at a time, and the next pull goes out only when the loop takes the
    // next message: a message never waits in the client's buffer, where nothing would send its
    // progress signals and the server would send it again to another instance after ackWaitMs.
    // Up to `concurrency` messages are handled at once, each with its own progress signals.
    // A consumer or stream removed on the server (the server removes a broadcast consumer after
    // `BROADCAST_INACTIVE_MS` offline) ends the loop instead of waiting for it forever: the loop is
    // reported down and starts again with a growing wait, creating its consumer again.
    const stopping = new AbortController();
    const pull = (): Promise<ConsumerMessages> =>
      consumer.consume({ max_messages: 1, abort_on_missing_resource: true });
    const outcome = options.activationOutcome;
    const messages =
      outcome === undefined
        ? Promise.resolve(await pull())
        : this._pullAfterActivation(outcome, stopping, pull);
    const done = (async () => {
      const running = new Set<Promise<void>>();
      try {
        const active = await messages;
        if (active === undefined) {
          return;
        }
        for await (const message of active) {
          // A taken message keeps its place on the server while it waits for a free slot; its
          // lease is lost once a progress signal cannot go (fencing).
          const lease = new AbortController();
          const waiting = this._keepWorking(message, ackWaitMs, topic, options, lease);
          while (running.size >= concurrency) {
            await Promise.race(running);
          }
          clearInterval(waiting);
          if (stopping.signal.aborted) {
            // The run stops: a message taken while it waited for a slot is not begun, so the
            // stop never waits for it; the server sends it again at once.
            message.nak();
            continue;
          }
          const one: Promise<void> = this._handleOne(topic, message, options, ackWaitMs, lease)
            .catch((e: unknown) => {
              log.error('a message could not be settled', e, { stream, group: options.group });
            })
            .finally(() => {
              running.delete(one);
            });
          running.add(one);
        }
      } finally {
        await Promise.all(running);
      }
    })().catch((e: unknown) => {
      log.error('a consumer stopped', e, { stream, group: options.group });
    });
    return { messages, done, stream, name, stopping };
  }

  /** Waits for admission without holding up subscribe or a concurrent stop. */
  private async _pullAfterActivation(
    outcome: Promise<boolean>,
    stopping: AbortController,
    pull: () => Promise<ConsumerMessages>,
  ): Promise<ConsumerMessages | undefined> {
    const signal = AbortSignal.any([stopping.signal, this._closing.signal]);
    if (!(await this.whenActivated(outcome, signal)) || signal.aborted) {
      stopping.abort();
      return undefined;
    }
    return pull();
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
    lease: AbortController = new AbortController(),
  ): Promise<void> {
    const { headers, key, messageId } = this._headersOf(message.headers);
    // Retries in the process may outlast the server's wait; progress signals keep the message.
    const working = this._keepWorking(message, ackWaitMs, topic, options, lease);
    try {
      await options.onMessage(topic, {
        leaseLost: lease.signal,
        ...(key === undefined ? {} : { key }),
        value: wireValueTool.read(message.data),
        headers,
        messageId: messageId ?? `${message.info.stream}:${String(message.seq)}`,
        // Counted by the server, the first delivery included.
        deliveryCount: message.info.deliveryCount,
        writeCallFields: () => {
          natsCall.setAll({ stream: message.info.stream, sequence: message.info.streamSequence });
        },
      });
      message.ack();
    } catch {
      // The base logged why (`onMessage`); the error is not logged twice.
      log.debug('a message comes again', { topic, group: options.group });
      message.nak();
    } finally {
      clearInterval(working);
    }
  }

  /**
   * Sends progress signals for a message every half of `ackWaitMs`, until the timer is cleared.
   * One that cannot go (the connection closed) loses the lease: the next would come after
   * `ackWaitMs`, when the server gives the message to another consumer, so `lease` aborts and the
   * base stops the handler (fencing).
   */
  private _keepWorking(
    message: JsMsg,
    ackWaitMs: number,
    topic: string,
    options: WireConsumerOptions,
    lease: AbortController,
  ): NodeJS.Timeout {
    // A plain timer on purpose (CONTRIBUTING, backgroundWork): the lease lives inside this one message's
    // handler and must keep beating inside an edge invocation, where `backgroundWork.every` runs only
    // at the next tick.
    const working = setInterval(
      () => {
        try {
          message.working();
        } catch (e) {
          // The connection closed while the handler runs (the client throws synchronously here);
          // an error escaping the timer would end the process. The message comes again anyway.
          clearInterval(working);
          log.warn('progress signals stopped; the handler is stopped', e, {
            topic,
            group: options.group,
          });
          lease.abort(
            BrokerUnavailableError.from(e, {
              connection: this.name,
              driver: this.tech,
              op: 'working',
            }),
          );
        }
      },
      Math.max(1000, Math.floor(ackWaitMs / 2)),
    );
    return working;
  }

  private _ready(): Connected {
    return this.requireOpen(this._connected, 'NATS connection');
  }
}
