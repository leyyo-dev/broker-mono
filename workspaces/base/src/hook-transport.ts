import { randomUUID } from 'node:crypto';
import { DeveloperError, type HookTransport } from '@leyyo/core';
import type { BrokerBase, BrokerMessage, Subscription } from './base.ts';
import { HookRequestTimeoutError } from './errors/hook-request-timeout.error.ts';

/** What `brokerHookTransport` takes besides its broker. */
export interface BrokerHookTransportOptions {
  /**
   * The first part of the consumer groups, instead of the service name: `consume` reads in
   * `<group>.hook-<channel>`, `request` its answers in `<group>.hook-reply-<channel>.<instance>`
   * (the channel's dots as dashes). Kebab-case.
   */
  readonly group?: string;
  /** How long `request` waits for its answer, in milliseconds; 10000 by default. */
  readonly timeoutMs?: number;
}

/** The header of a request and its answer that matches them: a new id per request. */
export const HOOK_REQUEST_ID_HEADER = 'request-id';

/** The header of a request that names the topic of its answer, `leyyo.{channel}.reply`. */
export const HOOK_REPLY_TO_HEADER = 'reply-to';

/** The topic of a hook channel: `leyyo.{channel}`. */
const topicOf = (channel: string): string => `leyyo.${channel}`;

/** A channel as a part of a purpose: `sql.opened` -> `sql-opened`. */
const dashed = (channel: string): string => channel.replaceAll('.', '-');

/** A request waiting for its answer. */
interface Pending {
  readonly resolve: (data: unknown) => void;
}

/** The hook transport over a broker; see `brokerHookTransport`. */
class BrokerHookTransportImpl implements HookTransport {
  private readonly _broker: BrokerBase;
  private readonly _group: string | undefined;
  private readonly _timeoutMs: number;
  private readonly _pending = new Map<string, Pending>();
  private readonly _replies = new Map<string, Promise<Subscription>>();

  constructor(broker: BrokerBase, options: BrokerHookTransportOptions) {
    const timeoutMs = options.timeoutMs ?? 10_000;
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs <= 0) {
      throw new DeveloperError('leyyo.broker.invalid-options', 'timeoutMs is a positive integer', {
        broker: broker.name,
        option: 'timeoutMs',
        value: timeoutMs,
      });
    }
    this._broker = broker;
    this._group = options.group;
    this._timeoutMs = timeoutMs;
  }

  async send(channel: string, data: object): Promise<void> {
    const key = this._keyOf(data);
    await this._broker.$leyyo.publish(topicOf(channel), {
      ...(key === undefined ? {} : { key }),
      data,
    });
  }

  async request<R>(channel: string, data?: object): Promise<R> {
    const replyTopic = `${topicOf(channel)}.reply`;
    await this._repliesOf(channel, replyTopic);
    const id = randomUUID();
    let timer: NodeJS.Timeout | undefined;
    const answer = new Promise<R>((resolve, reject) => {
      timer = setTimeout(() => {
        this._pending.delete(id);
        reject(new HookRequestTimeoutError({ channel, timeoutMs: this._timeoutMs }));
      }, this._timeoutMs);
      this._pending.set(id, {
        resolve: (value) => {
          clearTimeout(timer);
          resolve(value as R);
        },
      });
    });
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
  ): Promise<() => Promise<void>> {
    const subscription = await this._broker.$leyyo.subscribe(
      {
        topics: topicOf(channel),
        purpose: `hook-${dashed(channel)}`,
        handler: (message: BrokerMessage) => handler(message.data),
      },
      this._group,
    );
    return () => subscription.stop();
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
          retries: 0,
          handler: (message: BrokerMessage) => {
            this._answer(message);
            return Promise.resolve();
          },
        },
        this._group,
      );
      this._replies.set(channel, replies);
      // A subscription that failed is tried again by the next request.
      replies.catch(() => {
        this._replies.delete(channel);
      });
    }
    return replies;
  }

  /** Hands an answer to the request of its id; answers to other requests are dropped. */
  private _answer(message: BrokerMessage): void {
    const id = message.headers[HOOK_REQUEST_ID_HEADER];
    const pending = id === undefined ? undefined : this._pending.get(id);
    if (id !== undefined && pending !== undefined) {
      this._pending.delete(id);
      pending.resolve(message.data);
    }
  }
}

/**
 * The hook transport over a broker (leyyo/common-mono's `docs/hooks.md`, section 3):
 * `brokers.hook(brokerHookTransport(brokers.get()))`. Topics are `leyyo.{channel}`, which only
 * Leyyo uses.
 * - `send` publishes the event to `leyyo.{channel}`, keyed `{area}:{name}` when the event has both,
 *   so the events of one source keep their order.
 * - `consume` subscribes to `leyyo.{channel}` in the group `<service>.hook-<channel>`, so one
 *   instance of the service takes each message; it returns what stops it.
 * - `request` publishes to `leyyo.{channel}` with a new id in `request-id` and the answer's topic,
 *   `leyyo.{channel}.reply`, in `reply-to`; the other side answers there with the same
 *   `request-id`. Each channel has one subscription to its answers per transport (a broadcast
 *   group, so every instance hears them), started by its first request. Use one transport per
 *   broker in a process: two would share that group.
 * @throws {DeveloperError} `leyyo.broker.invalid-options` for a `timeoutMs` that is not a positive
 * integer. `request` fails with `HookRequestTimeoutError` when no answer comes in time.
 */
export function brokerHookTransport(
  broker: BrokerBase,
  options: BrokerHookTransportOptions = {},
): HookTransport {
  return new BrokerHookTransportImpl(broker, options);
}
