import { randomUUID } from 'node:crypto';
import {
  closing,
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
  type WireMessage,
} from '@leyyo/broker';
import type {
  AsyncMessage,
  Connection,
  ConnectionOptions,
  ConsumerStatus,
  Publisher,
} from 'rabbitmq-client';
import { BrokerRabbitmqConfig, type BrokerRabbitmqOptions } from './config/rabbitmq.config.ts';
import { rabbitmqLibrary } from './rabbitmq-library.ts';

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

const log = logger.named('leyyo.broker.BrokerRabbitmq');

/** The codes of rabbitmq-client for a call that ran out of time. */
const TIMEOUT_CODES = new Set(['TIMEOUT', 'RPC_TIMEOUT']);
/**
 * The codes for a refused message or a limit of the server: a nack of a publish (a full queue
 * with `overflow: reject-publish`), `RESOURCE_ERROR` (506).
 */
const QUOTA_CODES = new Set(['NACK', 'RESOURCE_ERROR']);
/**
 * The reply codes of refused credentials or grants: `ACCESS_REFUSED` (403, a login or a resource the
 * user may not use), `NOT_ALLOWED` (530, a virtual host the user may not open).
 */
const AUTH_CODES = new Set(['ACCESS_REFUSED', 'NOT_ALLOWED']);
/** The text of RabbitMQ and of the client when a message is over the size it takes. */
const TOO_LARGE_TEXT = /larger than configured max size|exceeds maximum/i;

interface Connected {
  /** Declares and consumes; `native`. */
  readonly client: RabbitMqClient;
  /** Only publishes: an alarm of the server blocks it alone, never the consumers. */
  readonly outlet: RabbitMqClient;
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
 *
 * A quorum queue drops a message given back more than its delivery-limit (20 by default since
 * RabbitMQ 4.0) without a dead-letter exchange. The queues are declared without one (a group reads
 * several topics, and a changed argument would fail every queue declared before), so the driver
 * guards it: a message not handled on its `deliveryLimit`-th delivery goes to `<topic>.dlq`, and a
 * dead letter goes back to its queue as a new message, instead of being given back once more.
 *
 * It holds two connections: one declares and consumes, the other only publishes. An alarm of the
 * server (memory, disk) blocks every connection that publishes, so consuming goes on and empties
 * the queues, which ends the alarm.
 * @see AMQP 0-9-1
 */
export class BrokerRabbitmq extends BrokerBase<RabbitMqClient, BrokerRabbitmqOptions> {
  /** The prefix of the CloudEvents binding of this protocol. */
  protected override readonly cloudEventsPrefix = 'cloudEvents:';

  private readonly _library: BrokerRabbitmqNative;
  private _connected: Connected | undefined;
  /** The alarm of the server on the publishing connection. */
  private readonly _alarm = new ServerAlarm();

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
    // Options given in code are checked at attach; a config section when it is read.
    if ('options' in settings) {
      this._checkTransport(settings.options);
    }
  }

  /**
   * The options of the config, checked by the transport policy when they are read.
   * @throws {DeveloperError} `leyyo.core.transport.refused`, `leyyo.core.transport.no-reason`.
   */
  protected override toOptions(values: BrokerRabbitmqOptions): BrokerRabbitmqOptions {
    this._checkTransport(values);
    return values;
  }

  /**
   * Reports the connection to the transport policy of `@leyyo/core` (common-1660): off loopback it
   * goes over `amqps://` (or the `tls` of `.native(...)`) with the certificate verified (AMQP sends
   * the user and the password in plain text otherwise, `guest` when none is given), unless it has
   * an exception (`insecure`). The `hosts` of `.native(...)`, which rabbitmq-client connects to
   * instead of the host of the URL, are each checked.
   * @throws {DeveloperError} `leyyo.core.transport.refused`, `leyyo.core.transport.no-reason`.
   */
  private _checkTransport(options: BrokerRabbitmqOptions): void {
    const own = this._library.tls;
    const isTls = /^amqps:/i.test(options.url.trim()) || (own !== undefined && own !== false);
    const tls: TransportTls = !isTls
      ? 'none'
      : typeof own === 'object' && own.rejectUnauthorized === false
        ? 'unverified'
        : 'verified';
    const hosts = this._library.hosts;
    for (const address of hosts === undefined || hosts.length === 0 ? [options.url] : hosts) {
      transportPolicy.check({
        kind: 'rabbitmq',
        name: this.name,
        address,
        tls,
        // AMQP always signs in: the user of the URL or of .native(...), else guest.
        hasCredentials: true,
        insecure: options.insecure,
        setting:
          'BROKER_RABBITMQ_URL (amqps://; a private CA: .native({ tls: { ca } })), or BROKER_RABBITMQ_INSECURE_REASON',
      });
    }
  }

  /**
   * The connection that declares and consumes. Never publish through it: an alarm of the server
   * would then stop the consumers too.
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
   * Opens both connections and waits until they are up, at most the `connectionTimeout` of
   * `.native(...)` (10 s by default), with the address of the options (the `url` of
   * `.native(...)` cannot override it).
   * @throws {ConfigLoadError} when the config of the broker is missing or wrong;
   * {BrokerUnavailableError} when the server does not answer in time.
   */
  protected async open(signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted();
    if (this._connected !== undefined) {
      return;
    }
    const { url } = this.resolved();
    this.warnOverridden({ url }, this._library);
    // Loaded on the first open: an application whose broker never opens never loads it.
    const { Connection } = await rabbitmqLibrary.load();
    signal?.throwIfAborted();
    const connectionName =
      this._library.connectionName ?? `${systemInfo.serviceName ?? 'leyyo'}.${this.name}`;
    const client = new Connection({ ...this._library, connectionName, url });
    const outlet = new Connection({
      ...this._library,
      connectionName: `${connectionName}.publish`,
      url,
    });
    this._alarm.end();
    this._watch(client, 'consume', outlet);
    this._watch(outlet, 'publish', client);
    try {
      // Both are waited for, so no wait of the other is left behind when one fails.
      const opened = await Promise.allSettled([
        this._waitForReady(client, signal),
        this._waitForReady(outlet, signal),
      ]);
      const failed = opened.find((o) => o.status === 'rejected');
      if (failed !== undefined) {
        throw failed.reason;
      }
      signal?.throwIfAborted();
      this._connected = { client, outlet, publisher: outlet.createPublisher({ confirm: true }) };
    } catch (e) {
      client.unsafeDestroy();
      outlet.unsafeDestroy();
      throw BrokerUnavailableError.from(e, {
        connection: this.name,
        driver: this.tech,
        op: 'connect',
      });
    }
  }

  /**
   * Tells the state of one of the two connections: lost or blocked marks the broker down; it is up
   * again once both are ready. An alarm on the publishing one holds the publishes (`_alarm`).
   */
  private _watch(connection: Connection, role: 'consume' | 'publish', other: Connection): void {
    const report = (error: BrokerUnavailableError): void => {
      connections.find('broker', this.name)?.report(error);
    };
    const reportUp = (): void => {
      if (role === 'publish') {
        this._alarm.end();
      }
      if (connection.ready && other.ready) {
        connections.find('broker', this.name)?.report();
      }
    };
    // Without a listener, an 'error' event of the client (a lost connection, a restart of the
    // server) would end the process; the client reconnects on its own.
    connection.on('error', (e: unknown) => {
      log.error('the RabbitMQ connection failed; it reconnects', e, { broker: this.name, role });
      report(
        BrokerUnavailableError.from(e, {
          connection: this.name,
          driver: this.tech,
          op: 'connection',
        }),
      );
    });
    // Also after a reconnect: a new socket is not blocked, and no 'unblocked' comes for the old one.
    connection.on('connection', reportUp);
    connection.on('connection.blocked', (reason: string) => {
      log.warn('RabbitMQ blocked a connection (an alarm of the server) until the alarm ends', {
        broker: this.name,
        role,
        reason,
      });
      if (role === 'publish') {
        this._alarm.start(this._alarmLimitMs());
      }
      report(this._blockedError('connection'));
    });
    connection.on('connection.unblocked', () => {
      log.info('RabbitMQ unblocked a connection', { broker: this.name, role });
      reportUp();
    });
  }

  private _blockedError(op: string): BrokerUnavailableError {
    return new BrokerUnavailableError({
      connection: this.name,
      driver: this.tech,
      op,
      reason: 'blocked',
    });
  }

  private async _waitForReady(client: Connection, signal?: AbortSignal): Promise<void> {
    if (client.ready) {
      return;
    }
    const { promise, resolve, reject } = Promise.withResolvers<undefined>();
    let lastFailure: unknown;
    const onError = (error: unknown): void => {
      lastFailure = error;
    };
    const onReady = (): void => {
      resolve(undefined);
    };
    const onAbort = (): void => {
      reject(
        new BrokerUnavailableError({ connection: this.name, driver: this.tech, op: 'connect' }),
      );
    };
    const timer = setTimeout(() => {
      reject(
        BrokerUnavailableError.from(lastFailure, {
          connection: this.name,
          driver: this.tech,
          op: 'connect',
        }),
      );
    }, this._connectTimeoutMs());
    client.on('error', onError);
    client.once('connection', onReady);
    signal?.addEventListener('abort', onAbort, { once: true });
    try {
      signal?.throwIfAborted();
      await promise;
    } finally {
      clearTimeout(timer);
      client.removeListener('error', onError);
      client.removeListener('connection', onReady);
      signal?.removeEventListener('abort', onAbort);
    }
  }

  protected async disconnect(signal?: AbortSignal): Promise<void> {
    const connected = this._connected;
    this._connected = undefined;
    if (connected === undefined) {
      return;
    }
    const fallback = AbortSignal.timeout(this._connectTimeoutMs());
    const deadline = signal === undefined ? fallback : AbortSignal.any([signal, fallback]);
    const stopped = Promise.withResolvers<undefined>();
    const onAbort = (): void => {
      connected.client.unsafeDestroy();
      connected.outlet.unsafeDestroy();
      stopped.resolve(undefined);
    };
    if (deadline.aborted) {
      onAbort();
      return;
    }
    deadline.addEventListener('abort', onAbort, { once: true });
    try {
      await Promise.race([this._closeConnected(connected, deadline), stopped.promise]);
    } finally {
      deadline.removeEventListener('abort', onAbort);
      this._alarm.end();
    }
  }

  private async _closeConnected(connected: Connected, deadline: AbortSignal): Promise<void> {
    const quietly = (what: string, close: () => Promise<void>): Promise<unknown> =>
      closing.quietly(close, { area: 'broker', tech: 'rabbitmq', what });
    const closeOutlet = async (): Promise<void> => {
      await quietly('publisher', () => connected.publisher.close());
      if (!deadline.aborted) {
        await quietly('outlet', () => connected.outlet.close());
      }
    };
    // Together: a blocked publishing connection never keeps the other one open.
    await Promise.all([closeOutlet(), quietly('client', () => connected.client.close())]);
  }

  /**
   * The health check's question: a passive declare of `amq.fanout`, which every virtual host has;
   * a round trip that changes nothing on the server, on both connections.
   */
  protected override async pingServer(): Promise<void> {
    const { client, outlet } = this._ready();
    await Promise.all(
      [client, outlet].map((c) => c.exchangeDeclare({ exchange: 'amq.fanout', passive: true })),
    );
  }

  /**
   * Timeouts of the client are `BrokerTimeoutError`; a nack of a publish or `RESOURCE_ERROR`
   * `BrokerQuotaError`; a message over the server's `max_message_size` (`PRECONDITION_FAILED`) or a
   * frame over its size `BrokerMessageTooLargeError`; `ACCESS_REFUSED` and `NOT_ALLOWED`
   * `BrokerAuthenticationError`. The rest is `BrokerUnavailableError`.
   */
  protected override errorClassOf(e: unknown): BrokerErrorClass | undefined {
    if (!(e instanceof Error)) {
      return undefined;
    }
    const code = (e as { code?: unknown }).code;
    if (typeof code !== 'string') {
      return undefined;
    }
    return AUTH_CODES.has(code)
      ? BrokerAuthenticationError
      : TIMEOUT_CODES.has(code)
        ? BrokerTimeoutError
        : QUOTA_CODES.has(code)
          ? BrokerQuotaError
          : (code === 'PRECONDITION_FAILED' || code === 'CODEC') && TOO_LARGE_TEXT.test(e.message)
            ? BrokerMessageTooLargeError
            : undefined;
  }

  /** The library carries bytes: a value in a binary format goes as it is (broker-11). */
  override readonly canCarryBytes: boolean = true;

  protected send(topic: string, messages: readonly WireMessage[]): Promise<void> {
    // A dead letter waits for the end of an alarm: failing at once would give its message back and
    // take it again in a tight loop.
    return this._sendAll(topic, messages, {
      limitMs: topic.endsWith(BROKER_DLQ_SUFFIX) ? this._alarmLimitMs() : 0,
    });
  }

  private async _sendAll(
    topic: string,
    messages: readonly WireMessage[],
    wait: AlarmWait,
  ): Promise<void> {
    for (const m of messages) {
      await this._publish(
        {
          exchange: topic,
          routingKey: '',
          durable: true,
          messageId: randomUUID(),
          contentType: m.headers['content-type'] ?? 'application/json',
          headers: { ...m.headers, ...(m.key === undefined ? {} : { [BROKER_KEY_HEADER]: m.key }) },
        },
        wireValueTool.write(m.value),
        wait,
      );
    }
  }

  /**
   * Publishes one message and waits for its confirm. While an alarm of the server is on nothing is
   * written (the client would keep it and send it after its call failed): the publish waits as
   * `wait` says. One already written when the alarm began fails after `_alarmLimitMs`; the
   * server may still take it later.
   * @throws {BrokerUnavailableError} When the alarm did not end in time; nothing was sent.
   * @throws {BrokerTimeoutError} When the alarm holds the confirm back.
   */
  private async _publish(
    envelope: Parameters<Publisher['send']>[0],
    body: Parameters<Publisher['send']>[1],
    wait: AlarmWait,
  ): Promise<void> {
    this._ready();
    if (!(await this._alarm.ended(wait))) {
      throw this._blockedError('publish');
    }
    const { publisher } = this._ready();
    const held = Promise.withResolvers<never>();
    const giveUp = (): void => {
      held.reject(
        new BrokerTimeoutError({
          connection: this.name,
          driver: this.tech,
          op: 'publish',
          timeoutMs: this._alarmLimitMs(),
        }),
      );
    };
    const until = 'until' in wait ? wait.until : undefined;
    if (until === undefined) {
      this._alarm.inFlight.add(giveUp);
    } else {
      until.addEventListener('abort', giveUp, { once: true });
    }
    try {
      await Promise.race([publisher.send(envelope, body), held.promise]);
    } finally {
      this._alarm.inFlight.delete(giveUp);
      until?.removeEventListener('abort', giveUp);
    }
  }

  /** How long a call may be held by an alarm: the connect timeout, within `callTimeoutMs`. */
  private _alarmLimitMs(): number {
    const callMs = this.resolved().callTimeoutMs ?? 0;
    const connectMs = this._connectTimeoutMs();
    return callMs > 0 ? Math.min(callMs, connectMs) : connectMs;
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
    const deliveryLimit = this.resolved().deliveryLimit;
    if (
      deliveryLimit !== undefined &&
      (!Number.isSafeInteger(deliveryLimit) || deliveryLimit < 1 || deliveryLimit > 1000)
    ) {
      throw new DeveloperError(
        'leyyo.broker.rabbitmq.invalid-delivery-limit',
        'deliveryLimit is an integer from 1 to 1000',
        {
          connection: this.name,
          driver: this.tech,
          value: deliveryLimit,
          hint: 'deliveryLimit is the delivery-limit of the quorum queues (20 by default since RabbitMQ 4.0, or the one of a policy); a message not handled on that delivery goes to the dead letters.',
          fix: 'Set BROKER_RABBITMQ_DELIVERY_LIMIT to the delivery-limit of the queues, e.g. 20, or leave it out.',
        },
      );
    }
    // A replay reads the queue that keeps the dead letters of the .dlq topic.
    const queue = options.isKept === true ? (options.topics[0] ?? options.group) : options.group;
    const queueOptions = options.isBroadcast
      ? { exclusive: true, durable: false }
      : { durable: true, arguments: QUORUM };
    const queueBindings = options.topics.map((exchange) => ({ queue, exchange }));
    const outcome = options.activationOutcome;
    const settings: Parameters<Connection['createConsumer']>[0] = {
      queue,
      queueOptions,
      queueBindings,
      ...(outcome === undefined ? {} : { lazy: true }),
      qos: { prefetchCount: concurrency },
      concurrency,
      // A message the base could not handle (nor move to its dead letters) comes again.
      requeue: true,
    };
    if (outcome === undefined) {
      return this._openConsumer(client, queue, settings, options);
    }
    const prepare = async (): Promise<void> => {
      options.signal?.throwIfAborted();
      await client.queueDeclare({ queue, ...queueOptions });
      for (const binding of queueBindings) {
        options.signal?.throwIfAborted();
        await client.queueBind(binding);
      }
      options.signal?.throwIfAborted();
    };
    return prepare().then(() => this._openConsumer(client, queue, settings, options, outcome));
  }

  private _openConsumer(
    client: Connection,
    queue: string,
    settings: Parameters<Connection['createConsumer']>[0],
    options: WireConsumerOptions,
    outcome?: Promise<boolean>,
  ): Promise<WireConsumer> {
    const consumer = client.createConsumer(settings, (message) =>
      this._handleMessage(queue, message, options, leases.take()),
    );
    const leases = new ChannelLeases(consumer, this.name, options.group);
    // Kept for the consumer's life: a failed handler, ack or channel setup and a cancel by the
    // server are emitted as 'error', which would end the process without a listener. The client
    // sets the consumer up again on its own.
    let ready = false;
    consumer.on('error', (e: unknown) => {
      ready = false;
      log.error('a RabbitMQ consumer failed', e, { broker: this.name, group: options.group });
    });
    if (outcome !== undefined) {
      consumer.on('ready', () => {
        ready = true;
      });
      const stopping = new AbortController();
      const starting = this.whenActivated(outcome, stopping.signal)
        .then((active) => {
          if (active) {
            consumer.start();
          }
        })
        .catch((error: unknown) => {
          log.error('the prepared consumer did not start', error, { group: options.group });
        });
      return Promise.resolve({
        isRunning: () => ready && !stopping.signal.aborted,
        lag: () => this._lagOf(client, queue),
        stop: async () => {
          stopping.abort();
          leases.stop();
          await starting;
          await consumer.close();
        },
      });
    }
    return new Promise((resolve, reject) => {
      const signal = options.signal;
      const settle = (): void => {
        consumer.off('ready', onReady);
        consumer.off('error', onError);
        signal?.removeEventListener('abort', onAbort);
      };
      const onError = (e: unknown): void => {
        settle();
        // The caller gets no consumer to stop, so this one stops trying.
        void closing.quietly(() => consumer.close(), {
          area: 'broker',
          tech: 'rabbitmq',
          what: 'consumer',
        });
        reject(
          BrokerUnavailableError.from(e, {
            connection: this.name,
            driver: this.tech,
            op: 'subscribe',
          }),
        );
      };
      const onAbort = (): void => {
        // The call ran out of time while the client still sets the consumer up (it tries again
        // on its own without end): it is closed, never left trying in the background.
        settle();
        void closing.quietly(() => consumer.close(), {
          area: 'broker',
          tech: 'rabbitmq',
          what: 'consumer',
        });
        const reason: unknown = signal?.reason;
        reject(
          reason instanceof Error
            ? reason
            : new BrokerUnavailableError({
                connection: this.name,
                driver: this.tech,
                op: 'subscribe',
              }),
        );
      };
      const onReady = (): void => {
        settle();
        resolve({
          lag: () => this._lagOf(client, queue),
          stop: async () => {
            leases.stop();
            await consumer.close();
          },
        });
      };
      if (signal?.aborted === true) {
        onAbort();
        return;
      }
      consumer.once('ready', onReady);
      consumer.once('error', onError);
      signal?.addEventListener('abort', onAbort, { once: true });
    });
  }

  /**
   * The messages waiting in the group's queue: the `messageCount` of a passive declare, one
   * question of the server. The ones in hand (delivered, not yet acknowledged) are not counted.
   */
  private async _lagOf(client: Connection, queue: string): Promise<number> {
    const { messageCount } = await client.queueDeclare({ queue, passive: true });
    return messageCount;
  }

  /**
   * The health check: both connections are up now, so one lost while the client reconnects, or
   * blocked by an alarm of the server, counts as down, and the server answers a passive declare (`pingServer`).
   * @throws {BrokerUnavailableError} When it is not connected or the server does not answer.
   */
  override async ping(): Promise<void> {
    if (this._alarm.isOn) {
      throw this._blockedError('ping');
    }
    if (this._connected?.client.ready !== true || !this._connected.outlet.ready) {
      throw new BrokerUnavailableError({ connection: this.name, driver: this.tech, op: 'ping' });
    }
    await super.ping();
  }

  /**
   * Hands a message to the base. One the base did not handle (its dead letters could not be
   * written, a timed-out handler still runs, the consumer stops) is given back to the queue,
   * unless this is its `deliveryLimit`-th delivery: then the quorum queue would drop it, so it
   * goes to the dead letters of its topic, or, when it is a dead letter, back to its queue as a
   * new message (`_keep`).
   */
  private async _handleMessage(
    queue: string,
    message: AsyncMessage,
    options: WireConsumerOptions,
    lease: Lease = {
      lost: new AbortController().signal,
      stopped: new AbortController().signal,
      end: () => undefined,
    },
  ): Promise<ConsumerStatus> {
    try {
      return await this._handleLeased(queue, message, options, lease);
    } finally {
      lease.end();
    }
  }

  /** `_handleMessage` with the lease of the message's channel. */
  private async _handleLeased(
    queue: string,
    message: AsyncMessage,
    options: WireConsumerOptions,
    { lost, stopped }: Lease,
  ): Promise<ConsumerStatus> {
    const headers: Record<string, string> = {};
    let key: string | undefined;
    for (const [name, value] of Object.entries(message.headers ?? {})) {
      const text = BrokerRabbitmq.headerTextOf(value);
      if (text === undefined || name === DELIVERY_COUNT_HEADER) {
        continue;
      }
      if (name === BROKER_KEY_HEADER) {
        key = text;
      } else {
        headers[name] = text;
      }
    }
    // A dead letter put back by `_keep` comes through the default exchange; its topic is the one
    // of its dead letters.
    const topic =
      message.exchange === '' && headers['dlq-topic'] !== undefined
        ? headers['dlq-topic'] + BROKER_DLQ_SUFFIX
        : message.exchange;
    // Earlier deliveries returned without being handled, counted by the quorum queue.
    const delivery = Number(message.headers?.[DELIVERY_COUNT_HEADER] ?? 0) + 1;
    const wire: WireMessage = {
      ...(key === undefined ? {} : { key }),
      value: wireValueTool.read(message.rawBody),
      headers,
      ...(message.messageId === undefined ? {} : { messageId: message.messageId }),
      leaseLost: lost,
      ...(Number.isSafeInteger(delivery) ? { deliveryCount: delivery } : {}),
    };
    try {
      await options.onMessage(topic, wire);
    } catch (e) {
      if (lost.aborted) {
        // Its channel closed: it comes again to another consumer, never to the dead letters here.
        throw e;
      }
      const limit = this.resolved().deliveryLimit ?? DEFAULT_DELIVERY_LIMIT;
      if (!Number.isSafeInteger(delivery) || delivery < limit) {
        // Not handled: the queue gives it again.
        throw e;
      }
      const until = AbortSignal.any([lost, stopped]);
      await this._beforeDrop(queue, topic, message, wire, e, delivery, options.group, until);
    }
    // Loaded already: the broker opened before it took the message.
    return (await rabbitmqLibrary.load()).ConsumerStatus.ACK;
  }

  /**
   * Keeps a message the quorum queue would drop: one of a topic goes to its dead letters, a dead
   * letter back to the queue it came from, as a new message. When that fails too, the message is
   * given back (and dropped by the queue), with an error log. An alarm of the server is waited out
   * `until` the consumer stops or loses the message: giving up earlier would lose it.
   */
  private async _beforeDrop(
    queue: string,
    topic: string,
    message: AsyncMessage,
    wire: WireMessage,
    error: unknown,
    delivery: number,
    group: string,
    until: AbortSignal,
  ): Promise<void> {
    const context = { broker: this.name, topic, group, delivery, messageId: message.messageId };
    try {
      if (topic.endsWith(BROKER_DLQ_SUFFIX)) {
        await this._keep(queue, message, until);
        // The base logged the error itself (`onMessage`).
        log.warn('a dead letter reached the delivery limit; it is put back as a new message', {
          ...context,
          failure: error instanceof Error ? error.name : typeof error,
        });
        return;
      }
      await this._sendAll(
        topic + BROKER_DLQ_SUFFIX,
        [
          {
            ...(wire.key === undefined ? {} : { key: wire.key }),
            value: wire.value,
            headers: {
              ...this.storedHeadersOf(wire.headers),
              'dlq-error': this.errorNameOf(error),
              'dlq-attempts': String(delivery),
              'dlq-topic': topic,
            },
          },
        ],
        { until },
      );
      log.error('a message reached the delivery limit; it goes to the dead letters', {
        ...context,
        failure: error instanceof Error ? error.name : typeof error,
      });
    } catch (e) {
      log.error(
        'a message reached the delivery limit and could not be kept; the queue drops it',
        e,
        { ...context, failure: error instanceof Error ? error.name : typeof error },
      );
      throw error;
    }
  }

  /** Puts a message back at the end of its queue as a new one, through the default exchange. */
  private async _keep(queue: string, message: AsyncMessage, until: AbortSignal): Promise<void> {
    const headers = Object.fromEntries(
      Object.entries(message.headers ?? {}).filter(([name]) => name !== DELIVERY_COUNT_HEADER),
    );
    await this._publish(
      {
        exchange: '',
        routingKey: queue,
        durable: true,
        ...(message.messageId === undefined ? {} : { messageId: message.messageId }),
        ...(message.contentType === undefined ? {} : { contentType: message.contentType }),
        headers,
      },
      message.rawBody,
      { until },
    );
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

/** The header in which a quorum queue counts the deliveries of a message that were given back. */
const DELIVERY_COUNT_HEADER = 'x-delivery-count';

/** The delivery-limit of a quorum queue since RabbitMQ 4.0, when no policy sets another. */
const DEFAULT_DELIVERY_LIMIT = 20;

/** How long a publish waits for the end of an alarm: at most a time, or until a signal aborts. */
type AlarmWait = { readonly limitMs: number } | { readonly until: AbortSignal };

/**
 * An alarm of the server (memory, disk) on the publishing connection, from `connection.blocked`
 * to `connection.unblocked` or a new connection.
 */
class ServerAlarm {
  /** Told once when an alarm lasts longer than its limit: the publishes waiting for a confirm. */
  readonly inFlight = new Set<() => void>();
  private _over: PromiseWithResolvers<undefined> | undefined;
  private _timer: ReturnType<typeof setTimeout> | undefined;

  get isOn(): boolean {
    return this._over !== undefined;
  }

  start(limitMs: number): void {
    if (this._over !== undefined) {
      return;
    }
    this._over = Promise.withResolvers<undefined>();
    this._timer = setTimeout(() => {
      for (const giveUp of this.inFlight) {
        giveUp();
      }
    }, limitMs);
  }

  end(): void {
    clearTimeout(this._timer);
    const over = this._over;
    this._over = undefined;
    over?.resolve(undefined);
  }

  /** Waits for the end of the alarm; `false` when it is still on after the wait. */
  async ended(wait: AlarmWait): Promise<boolean> {
    if (!this.isOn) {
      return true;
    }
    if ('limitMs' in wait && wait.limitMs <= 0) {
      return false;
    }
    const until = 'until' in wait ? wait.until : AbortSignal.timeout(wait.limitMs);
    const aborted = Promise.withResolvers<undefined>();
    const onAbort = (): void => {
      aborted.resolve(undefined);
    };
    until.addEventListener('abort', onAbort, { once: true });
    try {
      // Again: an alarm may come back before this one goes on.
      for (;;) {
        const over = this._over;
        if (over === undefined || until.aborted) {
          return over === undefined;
        }
        await Promise.race([over.promise, aborted.promise]);
      }
    } finally {
      until.removeEventListener('abort', onAbort);
    }
  }
}

/** The lease of one message: lost when its channel closes; `end` once it is settled. */
interface Lease {
  readonly lost: AbortSignal;
  /** Aborted when the consumer stops. */
  readonly stopped: AbortSignal;
  readonly end: () => void;
}

/** A channel of the client, as far as its close is watched. */
interface WatchedChannel {
  once(event: 'close', listener: () => void): unknown;
}

/**
 * The leases of the messages a consumer handles, per channel. A message can be acknowledged only
 * on the channel it came on; once that channel closes (the connection went, the server closed it)
 * the queue gives the message to another consumer, so its lease is lost and the base stops its
 * handler (fencing). rabbitmq-client tells no consumer of a closed channel, so the consumer's
 * current channel (`_ch`, not public) is watched; without one only the connection's errors are
 * logged and the handler runs on (the ack then fails and the message comes again).
 */
class ChannelLeases {
  private readonly _consumer: object;
  private readonly _broker: string;
  private readonly _group: string;
  private readonly _stopping = new AbortController();
  private readonly _byChannel = new Map<object, Set<AbortController>>();

  constructor(consumer: object, broker: string, group: string) {
    this._consumer = consumer;
    this._broker = broker;
    this._group = group;
  }

  /** The lease of a message that came now, on the consumer's current channel. */
  take(): Lease {
    const controller = new AbortController();
    const channel = (this._consumer as { readonly _ch?: unknown })._ch;
    if (!ChannelLeases._isWatchable(channel)) {
      return { lost: controller.signal, stopped: this._stopping.signal, end: () => undefined };
    }
    let held = this._byChannel.get(channel);
    if (held === undefined) {
      const fresh = new Set<AbortController>();
      held = fresh;
      this._byChannel.set(channel, fresh);
      channel.once('close', () => {
        this._byChannel.delete(channel);
        if (fresh.size > 0) {
          log.warn('the channel of running messages closed; their handlers are stopped', {
            broker: this._broker,
            group: this._group,
            messages: fresh.size,
          });
        }
        for (const lease of fresh) {
          lease.abort(
            new BrokerUnavailableError({
              connection: this._broker,
              driver: 'rabbitmq',
              op: 'channel',
            }),
          );
        }
        fresh.clear();
      });
    }
    const leases = held;
    leases.add(controller);
    return {
      lost: controller.signal,
      stopped: this._stopping.signal,
      end: () => {
        leases.delete(controller);
      },
    };
  }

  /** The consumer stops: what waits for an alarm to end gives up. */
  stop(): void {
    this._stopping.abort();
  }

  private static _isWatchable(channel: unknown): channel is WatchedChannel & object {
    return (
      typeof channel === 'object' &&
      channel !== null &&
      typeof (channel as { once?: unknown }).once === 'function'
    );
  }
}
