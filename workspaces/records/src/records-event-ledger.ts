import { createHash, randomUUID } from 'node:crypto';
import { DeveloperError, logger } from '@leyyo/core';
import {
  RecordCollection,
  RecordConflictError,
  recordStores,
  type StoreTransaction,
  type StoreValue,
} from '@leyyo/record';
import type { BrokerEventLedger } from '@leyyo/broker';
import { FQN } from './leyyo/namespace.ts';

/** The namespace of the collection: the table is `{prefix}broker_{collection}`. */
export const BROKER_RECORDS_NAMESPACE = 'broker';

/** The name of the collection in its namespace when `collection` is left out. */
export const BROKER_RECORDS_NAME = 'inbox';

/** An event of a group as the collection keeps it: held by a claim, or finished. */
export interface InboxEventBody extends StoreValue {
  readonly topic: string;
  readonly group: string;
  readonly eventId: string;
  /** The claim of the delivery that holds the event; absent once the event is finished. */
  readonly claim?: string;
  /**
   * When the hold or the window ends, in milliseconds since the epoch by the store's clock; the
   * TTL field.
   */
  readonly expiresAt: number;
}

/** Options of the ledger on the records; `BrokerInboxRecords.configure` takes them. */
export interface RecordsEventLedgerOptions {
  /** The record store the events live in, by name (`recordStores.get(store)`, opened late). */
  readonly store: string;
  /**
   * The name of the collection in the namespace `broker`, lowercase snake_case; `inbox` by
   * default. The ledgers of several brokers on one record store may share it: they then drop each
   * other's copies, as brokers of several pods do.
   */
  readonly collection?: string;
  /**
   * How often, at most, a claim also removes the ended events (`expire`), in milliseconds; 10
   * minutes by default. An ended event reads as absent at once, so this only frees space.
   */
  readonly expireEveryMs?: number;
  /**
   * How long the offset to the store's clock is used before it is read again, in milliseconds
   * (`clockRefreshMs` of the collection); 10 s by default, `0` reads the store's clock every time.
   */
  readonly clockRefreshMs?: number;
}

/**
 * The inbox of a broker's consumers on the system records of `@leyyo/record`: the collection
 * `broker.inbox` (`leyyo_broker_inbox`) on any record store, one record per event of a group.
 */
export interface RecordsEventLedger extends BrokerEventLedger {
  /** `records:{store}`. */
  readonly name: string;
  /** The record collection, for a schema plan or a look at the events. */
  readonly records: RecordCollection<InboxEventBody>;
  /**
   * Finds the record store and checks it has a clock and `expire` (`start()` of the record
   * layer): in development and test (`SCHEMA_ON_START` of `@leyyo/core`) it makes the collection
   * first; then it checks that it exists, so in staging and production it stops until
   * `leyyo run core.schema` (the step `records.broker.{store}`) made it. The first claim, finish
   * or release does it when nobody called it; a failed one is tried again by the next call.
   * @throws {DeveloperError} `leyyo.record.missing-collection`, `leyyo.record.store.not-found`,
   * `leyyo.record.store.no-capability`.
   */
  open(): Promise<void>;
  /** Creates the collection and its index unless they exist (`ensure()` of the record layer). */
  ensure(): Promise<void>;
  /** Removes the ended events now; how many went (`-1` when the store does not say). */
  expire(): Promise<number>;
  /**
   * Marks the event finished in the transaction of its handler, while it still holds `claim`: in
   * `tx` of the record store (`recordStores.get(store).transaction(...)`), else in the open
   * transaction of its database.
   * @throws {DeveloperError} `leyyo.broker.records.no-transaction` when none is open;
   * `leyyo.record.foreign-transaction` for a `tx` of another store.
   */
  finishInTransaction(
    topic: string,
    group: string,
    eventId: string,
    claim: string,
    windowMs: number,
    tx?: object,
  ): Promise<boolean>;
  /** The key of an event of a group in the collection. */
  keyOf(topic: string, group: string, eventId: string): string;
}

const DEFAULT_EXPIRE_EVERY_MS = 600_000;

/** The start of a claim, as the ledgers of `@leyyo/broker` write theirs. */
const HELD = 'held:';

const log = logger.named(FQN.of('RecordsEventLedger'));

/**
 * Every step is one write that the store decides: a claim is an insert of the event's key (of many
 * pods one inserts), a release a removal at the revision read. Every time is the store's
 * (`now()` of the collection), never the pod's.
 */
class RecordsEventLedgerImpl implements RecordsEventLedger {
  readonly name: string;
  readonly records: RecordCollection<InboxEventBody>;
  private readonly _store: string;
  private readonly _expireEveryMs: number;
  private _opening: Promise<void> | undefined;
  private _expiredAt = Date.now();
  private _expiring: Promise<void> | undefined;

  constructor(options: RecordsEventLedgerOptions) {
    this._expireEveryMs = options.expireEveryMs ?? DEFAULT_EXPIRE_EVERY_MS;
    if (!Number.isSafeInteger(this._expireEveryMs) || this._expireEveryMs < 1) {
      throw new DeveloperError(
        'leyyo.broker.records.invalid-number',
        `expireEveryMs of the records inbox is a whole number of at least 1: ${String(this._expireEveryMs)}`,
        {
          name: 'expireEveryMs',
          value: this._expireEveryMs,
          hint: 'It is how often, at most, a claim also removes the ended events, in milliseconds.',
          fix: 'Leave it out for 10 minutes, or give e.g. { expireEveryMs: 300_000 }.',
        },
      );
    }
    this._store = options.store;
    this.name = `records:${options.store}`;
    this.records = RecordCollection.define<InboxEventBody>({
      namespace: BROKER_RECORDS_NAMESPACE,
      name: options.collection ?? BROKER_RECORDS_NAME,
      store: options.store,
      ttl: 'expiresAt',
      // Losing the inbox loses no message, a copy only runs again: a store that may lose it is fine.
      durability: 'ephemeral',
      ...(options.clockRefreshMs === undefined ? {} : { clockRefreshMs: options.clockRefreshMs }),
    });
  }

  open(): Promise<void> {
    this._opening ??= this.records.start().catch((e: unknown) => {
      this._opening = undefined;
      throw e;
    });
    return this._opening;
  }

  ensure(): Promise<void> {
    return this.records.ensure();
  }

  expire(): Promise<number> {
    return this.records.expire();
  }

  keyOf(topic: string, group: string, eventId: string): string {
    // A digest: the three names may be longer than a record key, and no separator is safe in them.
    return createHash('sha256')
      .update(JSON.stringify([topic, group, eventId]))
      .digest('hex');
  }

  async claim(
    topic: string,
    group: string,
    eventId: string,
    holdMs: number,
  ): Promise<string | undefined> {
    await this.open();
    const claim = `${HELD}${randomUUID()}`;
    const expiresAt = (await this.records.now()) + holdMs;
    // One insert: a held or finished event is there and answers; an ended one is removed first.
    const done = await this.records.insertIfAbsent(this.keyOf(topic, group, eventId), {
      topic,
      group,
      eventId,
      claim,
      expiresAt,
    });
    this._expireWhenDue();
    return done.isInserted ? claim : undefined;
  }

  async isFinished(topic: string, group: string, eventId: string): Promise<boolean> {
    await this.open();
    // An ended record reads as absent; a held one carries its claim.
    const found = await this.records.get(this.keyOf(topic, group, eventId));
    return found !== undefined && found.value.claim === undefined;
  }

  async finish(topic: string, group: string, eventId: string, windowMs: number): Promise<void> {
    await this.open();
    const expiresAt = (await this.records.now()) + windowMs;
    await this.records.upsert(this.keyOf(topic, group, eventId), {
      topic,
      group,
      eventId,
      expiresAt,
    });
  }

  async finishInTransaction(
    topic: string,
    group: string,
    eventId: string,
    claim: string,
    windowMs: number,
    tx?: object,
  ): Promise<boolean> {
    if (tx === undefined && !recordStores.get(this._store).isInTransaction) {
      // Written on its own, the event would be done before the handler's work is.
      throw new DeveloperError(
        'leyyo.broker.records.no-transaction',
        `No transaction of the record store ${this._store} is open, so the event cannot join one`,
        {
          connection: this._store,
          hint: 'The call is outside a transaction, or inside one of another database than the inbox is in.',
          fix: 'Call brokerEvent.finishInTransaction() inside @Transactional or transaction(...) of the database of the record store, or hand it the tx of its own transaction: recordStores.get(store).transaction((tx) => brokerEvent.finishInTransaction(tx)).',
        },
      );
    }
    // Any object may come from a caller without types; `join` refuses one that is no transaction.
    const records = tx === undefined ? this.records : this.records.join(tx as StoreTransaction);
    const key = this.keyOf(topic, group, eventId);
    const expiresAt = (await this.records.now()) + windowMs;
    const found = await records.get(key);
    if (found?.value.claim !== claim) {
      return false;
    }
    try {
      // At the revision read: of two deliveries that hold the event in turn, one commits.
      await records.update(key, { topic, group, eventId, expiresAt }, found.revision);
      return true;
    } catch (e) {
      if (e instanceof RecordConflictError) {
        return false;
      }
      throw e;
    }
  }

  async release(topic: string, group: string, eventId: string, claim: string): Promise<void> {
    await this.open();
    const key = this.keyOf(topic, group, eventId);
    const found = await this.records.get(key);
    if (found?.value.claim !== claim) {
      return;
    }
    try {
      // At the revision read: an event another delivery claimed or finished meanwhile stays.
      await this.records.remove(key, found.revision);
    } catch (e) {
      if (!(e instanceof RecordConflictError)) {
        throw e;
      }
    }
  }

  /** Removes the ended events in the background, once per `expireEveryMs` at most. */
  private _expireWhenDue(): void {
    if (this._expiring !== undefined || Date.now() - this._expiredAt < this._expireEveryMs) {
      return;
    }
    this._expiredAt = Date.now();
    this._expiring = this.records
      .expire()
      .then(() => undefined)
      .catch((e: unknown) => {
        log.warn('the ended events of the inbox could not be removed', e, { store: this.name });
      })
      .finally(() => {
        this._expiring = undefined;
      });
  }
}

/**
 * A new event ledger on the system records of a record store; the application attaches it with
 * `BrokerInboxRecords.create().configure({ store: 'main' }).attach()`, tests build it here. The
 * schema step `records.broker.{store}` of `@leyyo/core` makes its collection
 * (`leyyo run core.schema`); in development and test the first use does.
 * @throws {DeveloperError} `leyyo.broker.records.invalid-number` for an `expireEveryMs` below 1,
 * `leyyo.record.invalid-name` for a collection name the record layer refuses.
 */
export function recordsEventLedger(options: RecordsEventLedgerOptions): RecordsEventLedger {
  return new RecordsEventLedgerImpl(options);
}
