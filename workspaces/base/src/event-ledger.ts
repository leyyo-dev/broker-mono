import { DeveloperError } from '@leyyo/core';
import type { CacheBase, CachePool } from '@leyyo/cache';

/**
 * What a broker remembers of the events its listeners ran (outbox-65): a message whose `event-id`
 * header names an event that a listener of its topic and group finished within `eventWindowMs`,
 * or one that holds it now, is dropped, so a message that the outbox's relay published twice (its
 * row's delete failed, another pod sent it again after the lease) runs once per group. The shape
 * of `EventLedger` of `@leyyo/queue`, kept here so the broker never depends on the queue, with a
 * `release` instead of a holder: the broker retries in its own process, so one claim covers every
 * try of a delivery.
 */
export interface BrokerEventLedger {
  /**
   * Claims the event of a message of a group before its first try, for `holdMs` from now (every
   * try of the delivery and the waits between them). Answers `false` when the event is finished
   * or held, and the message is dropped.
   */
  claim(topic: string, group: string, eventId: string, holdMs: number): Promise<boolean>;
  /** Marks the event finished for `windowMs` from now, once the message was settled. */
  finish(topic: string, group: string, eventId: string, windowMs: number): Promise<void>;
  /** Gives up the claim of a message that comes again (given back, a stop), so its next delivery runs. */
  release(topic: string, group: string, eventId: string): Promise<void>;
}

/** The most events the memory ledger keeps; past it the oldest is forgotten (`prd.6.1`). */
const MAX_MEMORY_EVENTS = 100_000;

/** The value of a held event in the cache, and of a finished one. */
const HELD = 'held';
const DONE = 'done';

/**
 * The ledger in the memory of the process: the default without a cache connection named
 * (`eventLedger`), so it drops a second copy only when the same pod takes it. Bounded to
 * `MAX_MEMORY_EVENTS`, the oldest forgotten first.
 */
class MemoryEventLedger implements BrokerEventLedger {
  private readonly _events = new Map<string, number>();

  claim(topic: string, group: string, eventId: string, holdMs: number): Promise<boolean> {
    const key = this._keyOf(topic, group, eventId);
    const expiresAt = this._events.get(key);
    if (expiresAt !== undefined && expiresAt > Date.now()) {
      return Promise.resolve(false);
    }
    this._set(key, Date.now() + holdMs);
    return Promise.resolve(true);
  }

  finish(topic: string, group: string, eventId: string, windowMs: number): Promise<void> {
    this._set(this._keyOf(topic, group, eventId), Date.now() + windowMs);
    return Promise.resolve();
  }

  release(topic: string, group: string, eventId: string): Promise<void> {
    this._events.delete(this._keyOf(topic, group, eventId));
    return Promise.resolve();
  }

  private _keyOf(topic: string, group: string, eventId: string): string {
    return `${topic}\u0000${group}\u0000${eventId}`;
  }

  /** Sets an event as the newest; forgets the oldest past the bound. */
  private _set(key: string, expiresAt: number): void {
    this._events.delete(key);
    this._events.set(key, expiresAt);
    if (this._events.size > MAX_MEMORY_EVENTS) {
      const oldest = this._events.keys().next();
      if (oldest.done !== true) {
        this._events.delete(oldest.value);
      }
    }
  }
}

/**
 * The ledger in a cache connection of `@leyyo/cache`, shared by every pod: a key per event
 * (`leyyo-event:<topic>:<group>:<event id>`, under the prefix of the cache), claimed with
 * `setIfAbsent` (one command, so of two pods only one claims), overwritten with `done` for the
 * window, deleted on a release. TTLs are whole seconds, rounded up.
 */
class CacheEventLedger implements BrokerEventLedger {
  constructor(private readonly _cache: CacheBase) {}

  claim(topic: string, group: string, eventId: string, holdMs: number): Promise<boolean> {
    return this._cache.setIfAbsent(this._keyOf(topic, group, eventId), HELD, this._seconds(holdMs));
  }

  finish(topic: string, group: string, eventId: string, windowMs: number): Promise<void> {
    return this._cache.set(this._keyOf(topic, group, eventId), DONE, this._seconds(windowMs));
  }

  async release(topic: string, group: string, eventId: string): Promise<void> {
    await this._cache.delete([this._keyOf(topic, group, eventId)]);
  }

  private _keyOf(topic: string, group: string, eventId: string): string {
    return `leyyo-event:${topic}:${group}:${eventId}`;
  }

  private _seconds(ms: number): number {
    return Math.max(1, Math.ceil(ms / 1000));
  }
}

/** A new memory ledger, one per broker: its events are never shared with another. */
export function createMemoryEventLedger(): BrokerEventLedger {
  return new MemoryEventLedger();
}

/**
 * The ledger in the cache connection `name` of `@leyyo/cache`, an optional peer loaded only here.
 * @throws {DeveloperError} `leyyo.broker.event-ledger-missing` when `@leyyo/cache` is not
 * installed; `leyyo.cache.not-found` of the cache when no connection has the name.
 */
export async function createCacheEventLedger(
  broker: string,
  name: string,
): Promise<BrokerEventLedger> {
  let pool: CachePool;
  try {
    ({ cache: pool } = await import('@leyyo/cache'));
  } catch (e) {
    throw new DeveloperError(
      'leyyo.broker.event-ledger-missing',
      'The event ledger names a cache, but @leyyo/cache is not installed',
      {
        broker,
        cache: name,
        error: e instanceof Error ? e.name : typeof e,
        hint: 'eventLedger (BROKER_{DRIVER}_EVENT_LEDGER, BROKER_EVENT_LEDGER) names a cache connection of @leyyo/cache, an optional peer of @leyyo/broker.',
        fix: 'Install @leyyo/cache with a driver (npm i @leyyo/cache @leyyo/cache-ioredis) and attach the cache, or leave eventLedger out to keep the events in memory.',
      },
    );
  }
  return new CacheEventLedger(pool.get(name));
}
