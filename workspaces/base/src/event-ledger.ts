import { randomUUID } from 'node:crypto';
import { DeveloperError } from '@leyyo/core';
import type { CacheBase, CachePool } from '@leyyo/cache';

/**
 * What a broker remembers of the events its listeners ran (outbox-65): a message whose `event-id`
 * header names an event that a listener of its topic and group finished within `eventWindowMs`
 * is dropped, and one whose event another delivery holds now waits for it, so a message that the outbox's relay published twice (its
 * row's delete failed, another pod sent it again after the lease) runs once per group. The shape
 * of `EventLedger` of `@leyyo/queue`, kept here so the broker never depends on the queue, with a
 * `release` instead of a holder: the broker retries in its own process, so one claim covers every
 * try of a delivery. A claim is a token of its delivery, so a release frees only its own claim,
 * never the one another delivery took after it expired.
 */
export interface BrokerEventLedger {
  /**
   * Claims the event of a message of a group before its first try, for `holdMs` from now (every
   * try of the delivery and the waits between them). Answers the claim, a token that `release`
   * takes, or `undefined` when the event is finished or held; `isFinished` tells which.
   */
  claim(topic: string, group: string, eventId: string, holdMs: number): Promise<string | undefined>;
  /**
   * Whether the event is finished and its window lasts: only then its message may be dropped. An
   * event that is held, free or unknown answers `false`: its holder may die, so its message stays.
   */
  isFinished(topic: string, group: string, eventId: string): Promise<boolean>;
  /** Marks the event finished for `windowMs` from now, once the message was settled. */
  finish(topic: string, group: string, eventId: string, windowMs: number): Promise<void>;
  /**
   * Gives up the claim of a message that comes again (given back, a stop), so its next delivery
   * runs; only while the event still holds this claim, so a delivery that outran its claim never
   * frees the claim another delivery took meanwhile.
   */
  release(topic: string, group: string, eventId: string, claim: string): Promise<void>;
  /**
   * Marks the event finished as a part of a transaction (`brokerEvent.finishInTransaction`): `tx`
   * when given, else the open transaction of the call. Only while the event still holds `claim`,
   * decided by the write itself, so of two deliveries only one commits; `false` when it does not.
   * Throws when there is no transaction to join. A ledger that shares no database with the handlers
   * leaves it out.
   */
  finishInTransaction?(
    topic: string,
    group: string,
    eventId: string,
    claim: string,
    windowMs: number,
    tx?: object,
  ): Promise<boolean>;
}

/** The most events the memory ledger keeps; past it the oldest is forgotten (`prd.6.1`). */
const MAX_MEMORY_EVENTS = 100_000;

/** The start of the value of a held event in the cache (`held:<uuid>`), and a finished one. */
const HELD = 'held:';
const DONE = 'done';

/** A new claim: a token of one delivery. */
function newClaim(): string {
  return `${HELD}${randomUUID()}`;
}

/** What the memory ledger keeps of an event: until when, and the claim that holds it. */
interface MemoryEvent {
  readonly expiresAt: number;
  readonly claim?: string;
}

/**
 * The ledger in the memory of the process: the default without a cache connection named
 * (`eventLedger`), so it drops a second copy only when the same pod takes it. Bounded to
 * `MAX_MEMORY_EVENTS`, the oldest forgotten first.
 */
class MemoryEventLedger implements BrokerEventLedger {
  private readonly _events = new Map<string, MemoryEvent>();

  claim(
    topic: string,
    group: string,
    eventId: string,
    holdMs: number,
  ): Promise<string | undefined> {
    const key = this._keyOf(topic, group, eventId);
    const found = this._events.get(key);
    if (found !== undefined && found.expiresAt > Date.now()) {
      return Promise.resolve(undefined);
    }
    const claim = newClaim();
    this._set(key, { expiresAt: Date.now() + holdMs, claim });
    return Promise.resolve(claim);
  }

  isFinished(topic: string, group: string, eventId: string): Promise<boolean> {
    const found = this._events.get(this._keyOf(topic, group, eventId));
    return Promise.resolve(
      found !== undefined && found.claim === undefined && found.expiresAt > Date.now(),
    );
  }

  finish(topic: string, group: string, eventId: string, windowMs: number): Promise<void> {
    this._set(this._keyOf(topic, group, eventId), { expiresAt: Date.now() + windowMs });
    return Promise.resolve();
  }

  release(topic: string, group: string, eventId: string, claim: string): Promise<void> {
    const key = this._keyOf(topic, group, eventId);
    if (this._events.get(key)?.claim === claim) {
      this._events.delete(key);
    }
    return Promise.resolve();
  }

  private _keyOf(topic: string, group: string, eventId: string): string {
    return `${topic}\u0000${group}\u0000${eventId}`;
  }

  /** Sets an event as the newest; forgets the oldest past the bound. */
  private _set(key: string, event: MemoryEvent): void {
    this._events.delete(key);
    this._events.set(key, event);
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
 * `setIfAbsent` (one command, so of two pods only one claims) with the claim as its value,
 * overwritten with `done` for the window, deleted on a release with `deleteIfEqual` only while it
 * holds the claim of the release. TTLs are whole seconds, rounded up.
 */
class CacheEventLedger implements BrokerEventLedger {
  constructor(private readonly _cache: CacheBase) {}

  async claim(
    topic: string,
    group: string,
    eventId: string,
    holdMs: number,
  ): Promise<string | undefined> {
    const claim = newClaim();
    const key = this._keyOf(topic, group, eventId);
    return (await this._cache.setIfAbsent(key, claim, this._seconds(holdMs))) ? claim : undefined;
  }

  async isFinished(topic: string, group: string, eventId: string): Promise<boolean> {
    return (await this._cache.get(this._keyOf(topic, group, eventId))) === DONE;
  }

  finish(topic: string, group: string, eventId: string, windowMs: number): Promise<void> {
    return this._cache.set(this._keyOf(topic, group, eventId), DONE, this._seconds(windowMs));
  }

  async release(topic: string, group: string, eventId: string, claim: string): Promise<void> {
    await this._cache.deleteIfEqual(this._keyOf(topic, group, eventId), claim);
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
  driver: string,
): Promise<BrokerEventLedger> {
  let pool: CachePool;
  try {
    ({ cache: pool } = await import('@leyyo/cache'));
  } catch (e) {
    throw new DeveloperError(
      'leyyo.broker.event-ledger-missing',
      'The event ledger names a cache, but @leyyo/cache is not installed',
      {
        connection: broker,
        driver,
        cache: name,
        error: e instanceof Error ? e.name : typeof e,
        hint: 'eventLedger (BROKER_{DRIVER}_EVENT_LEDGER, BROKER_EVENT_LEDGER) names a cache connection of @leyyo/cache, an optional peer of @leyyo/broker.',
        fix: 'Install @leyyo/cache with a driver (npm i @leyyo/cache @leyyo/cache-ioredis) and attach the cache, or leave eventLedger out to keep the events in memory.',
      },
    );
  }
  return new CacheEventLedger(pool.get(name));
}
