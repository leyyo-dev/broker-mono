import { randomUUID } from 'node:crypto';
import {
  BaseError,
  connections,
  DeveloperError,
  hookReplyTool,
  InternalServerError,
  logger,
  type HookConsumeOptions,
  type HookTransport,
} from '@leyyo/core';
import type { BrokerBase, BrokerMessage, Subscription } from './base.ts';
import { HookReplyInvalidError } from './errors/hook-reply-invalid.error.ts';
import { HookRequestTimeoutError } from './errors/hook-request-timeout.error.ts';
import { brokerRelay } from './relay.ts';
import { FQN } from './leyyo/namespace.ts';

/** What `brokerHookTransport` takes besides its broker. */
export interface BrokerHookTransportOptions {
  /**
   * The first part of the consumer groups, instead of the service name: `consume` reads in
   * `<group>.hook-<channel>`, `request` its answers in `<group>.hook-reply-<channel>.<instance>`
   * (the channel's dots as dashes). Kebab-case.
   */
  readonly group?: string;
  /**
   * The last part of the groups of one instance, instead of the pod's `HOSTNAME`: the `broadcast`
   * consumers and the answers of `request`. Kebab-case; for tests and for a process that runs
   * several transports on one broker.
   */
  readonly instance?: string;
  /** How long `request` waits for its answer, in milliseconds; 10000 by default. */
  readonly timeoutMs?: number;
}

/** What `brokerHookReplier` takes besides its broker. */
export interface BrokerHookReplierOptions {
  /** The first part of the consumer groups, instead of the service name. Kebab-case. */
  readonly group?: string;
  /** The last part of a `broadcast` group, instead of the pod's `HOSTNAME`. Kebab-case. */
  readonly instance?: string;
}

/** The other side of `request`: answers the requests of a channel with a `HookReply`. */
export interface BrokerHookReplier {
  /**
   * Answers the requests on `leyyo.{channel}`: runs `handler` with the data of each request and
   * publishes `hookReplyTool.ok(result)` to `leyyo.{channel}.reply` with the request's
   * `request-id`, or `hookReplyTool.fail(error)` when it throws (a Leyyo error as its public JSON,
   * anything else as an `InternalServerError`). A message without `request-id` is an event, not a
   * request, and is dropped. `options.mode` is that of `HookTransport.consume`. Returns what stops
   * it.
   * @throws {DeveloperError} `leyyo.broker.invalid-group`, `leyyo.broker.invalid-instance`.
   */
  answer<R>(
    channel: string,
    handler: (data: unknown) => Promise<R>,
    options?: HookConsumeOptions,
  ): Promise<() => Promise<void>>;
}

/** The header of a request and its answer that matches them: a new id per request. */
export const HOOK_REQUEST_ID_HEADER = 'request-id';

/** The header of a request that names the topic of its answer, `leyyo.{channel}.reply`. */
export const HOOK_REPLY_TO_HEADER = 'reply-to';

/** The topic of a hook channel: `leyyo.{channel}`. */
const topicOf = (channel: string): string => `leyyo.${channel}`;

/** A channel as a part of a purpose: `sql.opened` -> `sql-opened`. */
const dashed = (channel: string): string => channel.replaceAll('.', '-');

/** The topic of the answers of a hook channel: `leyyo.{channel}.reply`. */
const replyTopicOf = (channel: string): string => `${topicOf(channel)}.reply`;

/** The purpose of the consumers of a hook channel: `hook-<channel>`. */
const purposeOf = (channel: string): string => `hook-${dashed(channel)}`;

const transportLog = logger.named(FQN.of('BrokerHookTransport'));
const replierLog = logger.named(FQN.of('BrokerHookReplier'));

/** At most this many events wait for the broker to open; the oldest are dropped beyond it. */
const MAX_HELD = 1_000;

/** How often `_probe` sends a probe again while none came back. */
const PROBE_EVERY_MS = 250;

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

/** An event sent before its broker could take it. */
interface HeldEvent {
  readonly channel: string;
  readonly data: object;
}

/** A request waiting for its answer. */
interface Pending {
  readonly channel: string;
  readonly resolve: (data: unknown) => void;
  readonly reject: (error: Error) => void;
}

/** The hook transport over a broker; see `brokerHookTransport`. */
class BrokerHookTransportImpl implements HookTransport {
  private readonly _broker: BrokerBase;
  private readonly _group: string | undefined;
  private readonly _instance: string | undefined;
  private readonly _timeoutMs: number;
  private readonly _pending = new Map<string, Pending>();
  private readonly _replies = new Map<string, Promise<Subscription>>();
  /** Events sent before the broker could take them, in order (`send`). */
  private _held: HeldEvent[] = [];
  /** Removes the open listener that sends the held events; set while some are held. */
  private _unlisten: (() => void) | undefined;
  /** The run of `_sendHeld` under way, shared by the sends meanwhile. */
  private _sending: Promise<void> | undefined;
  /** Whether dropping held events was warned about, once per transport. */
  private _isOverflowWarned = false;

  constructor(broker: BrokerBase, options: BrokerHookTransportOptions) {
    const timeoutMs = options.timeoutMs ?? 10_000;
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs <= 0) {
      throw new DeveloperError('leyyo.broker.invalid-options', 'timeoutMs is a positive integer', {
        connection: broker.name,
        driver: broker.tech,
        option: 'timeoutMs',
        value: timeoutMs,
        hint: 'timeoutMs is how long a request waits for its answer, in whole milliseconds; it must be above zero.',
        fix: 'Give a whole number above 0, e.g. brokerHookTransport(broker, { timeoutMs: 10000 }), or leave it out for 10 s.',
      });
    }
    this._broker = broker;
    this._group = options.group;
    this._instance = options.instance;
    this._timeoutMs = timeoutMs;
  }

  async send(channel: string, data: object): Promise<void> {
    const broker = this._broker;
    if (!brokerRelay.isActive) {
      if (broker.$leyyo.isClosed()) {
        // The application is stopping (or the broker was closed): the events of the connections
        // that close after it, or while it closes, have nowhere to go, and sending would reopen
        // it or fail.
        transportLog.debug('a hook event after its broker closed is dropped', {
          channel,
          broker: broker.name,
        });
        // What waited for an open that will not come goes too.
        this._held = [];
        this._unlisten?.();
        this._unlisten = undefined;
        return;
      }
      if (!broker.isConnected && connections.find('broker', broker.name) === undefined) {
        // Its host has not taken it yet (another data source opened first at start): held until
        // the broker opens. Once taken, a publish opens a broker left for its first use.
        this._hold(channel, data);
        return;
      }
    }
    await this._sendHeld();
    await this._publish(channel, data);
  }

  async request<R>(channel: string, data?: object): Promise<R> {
    const replyTopic = replyTopicOf(channel);
    await this._repliesOf(channel, replyTopic);
    const id = randomUUID();
    let timer: NodeJS.Timeout | undefined;
    const answer = new Promise<R>((resolve, reject) => {
      timer = setTimeout(() => {
        this._pending.delete(id);
        reject(new HookRequestTimeoutError({ channel, timeoutMs: this._timeoutMs }));
      }, this._timeoutMs);
      this._pending.set(id, {
        channel,
        resolve: (value) => {
          clearTimeout(timer);
          resolve(value as R);
        },
        reject: (error) => {
          clearTimeout(timer);
          reject(error);
        },
      });
    });
    // The answer may settle while the publish still waits (a timeout shorter than the publish, a
    // quick error reply): handled here so it never rejects unobserved; the caller still gets it.
    answer.catch(() => undefined);
    try {
      await this._broker.$leyyo.publish(topicOf(channel), {
        key: id,
        data: data ?? {},
        headers: { [HOOK_REQUEST_ID_HEADER]: id, [HOOK_REPLY_TO_HEADER]: replyTopic },
      });
    } catch (e) {
      clearTimeout(timer);
      this._pending.delete(id);
      throw e;
    }
    return answer;
  }

  async consume(
    channel: string,
    handler: (data: unknown) => Promise<void>,
    options?: HookConsumeOptions,
  ): Promise<() => Promise<void>> {
    const subscription = await this._broker.$leyyo.subscribe(
      {
        topics: topicOf(channel),
        purpose: purposeOf(channel),
        isBroadcast: options?.mode === 'broadcast',
        handler: (message: BrokerMessage) => handler(message.data),
      },
      this._group,
      this._instance,
    );
    return () => subscription.stop();
  }

  /**
   * Publishes one event to `leyyo.{channel}`. One that fails because the broker closed meanwhile
   * (a stop while it was on its way) is dropped like the events sent after the close.
   */
  private async _publish(channel: string, data: object): Promise<void> {
    const key = this._keyOf(data);
    try {
      await this._broker.$leyyo.publish(topicOf(channel), {
        ...(key === undefined ? {} : { key }),
        data,
      });
    } catch (e) {
      if (!this._broker.$leyyo.isClosed()) {
        throw e;
      }
      transportLog.debug('a hook event after its broker closed is dropped', {
        channel,
        broker: this._broker.name,
      });
    }
  }

  /** Keeps an event until the broker opens; at most `MAX_HELD`, the oldest dropped beyond. */
  private _hold(channel: string, data: object): void {
    this._held.push({ channel, data });
    if (this._held.length > MAX_HELD) {
      this._held.shift();
      if (!this._isOverflowWarned) {
        this._isOverflowWarned = true;
        transportLog.warn('hook events wait for their broker to open; the oldest are dropped', {
          broker: this._broker.name,
          max: MAX_HELD,
        });
      }
    }
    this._unlisten ??= this._broker.$leyyo.onOpened(() => {
      this._sendHeld().catch((e: unknown) => {
        transportLog.warn('hook events held until the broker opened could not be sent', e, {
          broker: this._broker.name,
        });
      });
    });
  }

  /**
   * Sends the held events, in their order, once at a time: concurrent callers wait for the same
   * run. The first that fails stays held with the rest, for the next send or open.
   */
  private _sendHeld(): Promise<void> {
    if (this._held.length === 0) {
      return this._sending ?? Promise.resolve();
    }
    this._sending ??= (async () => {
      try {
        for (let next = this._held[0]; next !== undefined; next = this._held[0]) {
          await this._publish(next.channel, next.data);
          this._held.shift();
        }
        this._unlisten?.();
        this._unlisten = undefined;
      } finally {
        this._sending = undefined;
      }
    })();
    return this._sending;
  }

  /**
   * The key of an event, so the events of one source keep their order: `{area}:{name}` when the
   * data has both (the events of data sources), none otherwise.
   */
  private _keyOf(data: object): string | undefined {
    const { area, name } = data as { area?: unknown; name?: unknown };
    return typeof area === 'string' && typeof name === 'string' ? `${area}:${name}` : undefined;
  }

  /** The one subscription to the answers of a channel, started by its first request. */
  private _repliesOf(channel: string, replyTopic: string): Promise<Subscription> {
    let replies = this._replies.get(channel);
    if (replies === undefined) {
      replies = this._broker.$leyyo.subscribe(
        {
          topics: replyTopic,
          purpose: `hook-reply-${dashed(channel)}`,
          // Every instance hears every answer and takes only those of its own requests.
          isBroadcast: true,
          // Only what comes after: a new pod never reads the answers of the past (all of them
          // dropped by their id, but read one by one while its first request waits). Read before
          // the first request goes; `_probe` makes sure the reading has begun.
          waitsForAssignment: true,
          fromBeginning: false,
          retries: 0,
          handler: (message: BrokerMessage) => {
            this._answer(message);
            return Promise.resolve();
          },
        },
        this._group,
        this._instance,
      );
      replies = replies.then(async (subscription) => {
        await this._probe(channel, replyTopic);
        return subscription;
      });
      this._replies.set(channel, replies);
      // A subscription that failed is tried again by the next request.
      replies.catch(() => {
        this._replies.delete(channel);
      });
    }
    return replies;
  }

  /**
   * Sends probes to the answers of a channel until one comes back, at most `timeoutMs`: a new
   * Kafka group fixes where it starts some time after it joined, and an answer published before
   * that would pass unread. The other instances drop the probes by their id.
   */
  private async _probe(channel: string, replyTopic: string): Promise<void> {
    const id = randomUUID();
    // Set by the answer, so kept in an object the compiler does not narrow.
    const state = { isBack: false };
    const back = new Promise<void>((resolve) => {
      const done = (): void => {
        state.isBack = true;
        resolve();
      };
      this._pending.set(id, { channel, resolve: done, reject: done });
    });
    const end = Date.now() + this._timeoutMs;
    try {
      while (!state.isBack && Date.now() < end) {
        // Re-sent until one arrives; another key every time, so it may land on any partition.
        await this._broker.$leyyo.publish(replyTopic, {
          key: randomUUID(),
          data: hookReplyTool.ok(null),
          headers: { [HOOK_REQUEST_ID_HEADER]: id },
        });
        await Promise.race([back, sleep(PROBE_EVERY_MS)]);
      }
    } finally {
      this._pending.delete(id);
    }
    if (!state.isBack) {
      transportLog.warn('the answers of a hook channel may be missed: no probe came back', {
        channel,
        waitedMs: this._timeoutMs,
      });
    }
  }

  /**
   * Hands an answer to the request of its id, opened with `hookReplyTool.unwrap`; answers to other
   * requests are dropped. An answer that is not a `HookReply` fails the request with
   * `HookReplyInvalidError`.
   */
  private _answer(message: BrokerMessage): void {
    const id = message.headers[HOOK_REQUEST_ID_HEADER];
    const pending = id === undefined ? undefined : this._pending.get(id);
    if (id === undefined || pending === undefined) {
      return;
    }
    this._pending.delete(id);
    if (!hookReplyTool.isReply(message.data)) {
      pending.reject(new HookReplyInvalidError({ channel: pending.channel }));
      return;
    }
    try {
      pending.resolve(hookReplyTool.unwrap(message.data));
    } catch (e) {
      // `unwrap` throws the revived error, a `BaseError`; anything else is wrapped all the same.
      pending.reject(e instanceof Error ? e : InternalServerError.cast(e));
    }
  }
}

/** The replier over a broker; see `brokerHookReplier`. */
class BrokerHookReplierImpl implements BrokerHookReplier {
  private readonly _broker: BrokerBase;
  private readonly _group: string | undefined;
  private readonly _instance: string | undefined;

  constructor(broker: BrokerBase, options: BrokerHookReplierOptions) {
    this._broker = broker;
    this._group = options.group;
    this._instance = options.instance;
  }

  async answer<R>(
    channel: string,
    handler: (data: unknown) => Promise<R>,
    options?: HookConsumeOptions,
  ): Promise<() => Promise<void>> {
    const subscription = await this._broker.$leyyo.subscribe(
      {
        topics: topicOf(channel),
        purpose: purposeOf(channel),
        isBroadcast: options?.mode === 'broadcast',
        // A request may come right after the replier starts: read before answer() returns.
        waitsForAssignment: true,
        handler: (message: BrokerMessage) => this._reply(channel, message, handler),
      },
      this._group,
      this._instance,
    );
    return () => subscription.stop();
  }

  /**
   * Runs the handler for one request and publishes its reply. The reply goes to
   * `leyyo.{channel}.reply`, never to the request's `reply-to`, so a request cannot send it
   * elsewhere. A reply that cannot be published is logged and dropped: trying the message again
   * would run the handler again (a pause, a config change), and the requester times out anyway.
   */
  private async _reply<R>(
    channel: string,
    message: BrokerMessage,
    handler: (data: unknown) => Promise<R>,
  ): Promise<void> {
    const id = message.headers[HOOK_REQUEST_ID_HEADER];
    if (id === undefined) {
      replierLog.warn('a hook message without a request id was not answered', { channel });
      return;
    }
    let reply;
    try {
      reply = hookReplyTool.ok(await handler(message.data));
    } catch (e) {
      if (!(e instanceof BaseError)) {
        // Only an InternalServerError leaves; the cause stays in this log.
        replierLog.error('a hook request failed', e, { channel });
      }
      reply = hookReplyTool.fail(e);
    }
    try {
      await this._broker.$leyyo.publish(replyTopicOf(channel), {
        key: id,
        data: reply,
        headers: { [HOOK_REQUEST_ID_HEADER]: id },
      });
    } catch (e) {
      replierLog.error('the reply of a hook request could not be published; it is dropped', e, {
        channel,
      });
    }
  }
}

/**
 * The hook transport over a broker (leyyo/common-mono's `docs/hooks.md`, section 3):
 * `brokers.hook(brokerHookTransport(brokers.get()))`. Topics are `leyyo.{channel}`, which only
 * Leyyo uses.
 * - `send` publishes the event to `leyyo.{channel}`, keyed `{area}:{name}` when the event has both,
 *   so the events of one source keep their order. An event sent before the broker's host took it
 *   (a data source that opened first at start) is held, at most 1000, and published in order once
 *   the broker opens; one sent after the broker closed (the connections that close after it at
 *   shutdown) is dropped, logged at debug: neither reopens the broker nor logs a failed hook.
 * - `consume` subscribes to `leyyo.{channel}`: `shared` (the default) in the group
 *   `<service>.hook-<channel>`, so one instance of the service takes each message; `broadcast` in
 *   the group `<service>.hook-<channel>.<instance>` (the pod's `HOSTNAME`, `nam.9.7`), so every
 *   instance takes every message. It returns what stops it.
 * - `request` publishes to `leyyo.{channel}` with a new id in `request-id` and the answer's topic,
 *   `leyyo.{channel}.reply`, in `reply-to`; the other side answers there with a `HookReply` of
 *   `@leyyo/core` and the same `request-id` (`brokerHookReplier`). The request resolves with
 *   `hookReplyTool.unwrap(reply)`: the data, or the refusal thrown as its class when it is
 *   registered, else as a `BaseError` carrying its name. Each channel has one subscription to its
 *   answers per transport (a broadcast group, so every instance hears them), started by its first
 *   request. Two transports on one broker in a process need their own `instance`.
 * @throws {DeveloperError} `leyyo.broker.invalid-options` for a `timeoutMs` that is not a positive
 * integer. `request` fails with `HookRequestTimeoutError` when no answer comes in time and with
 * `HookReplyInvalidError` when the answer is not a `HookReply`.
 */
export function brokerHookTransport(
  broker: BrokerBase,
  options: BrokerHookTransportOptions = {},
): HookTransport {
  return new BrokerHookTransportImpl(broker, options);
}

/**
 * The other side of `brokerHookTransport`'s `request`, for a server of hooks (leyyo/common-mono's
 * `docs/hooks.md`, section 3.1): `brokerHookReplier(broker).answer('scheduler.jobs', (q) => ...)`
 * consumes the requests on `leyyo.{channel}` and publishes each `HookReply` to
 * `leyyo.{channel}.reply` with the request's `request-id`.
 */
export function brokerHookReplier(
  broker: BrokerBase,
  options: BrokerHookReplierOptions = {},
): BrokerHookReplier {
  return new BrokerHookReplierImpl(broker, options);
}
