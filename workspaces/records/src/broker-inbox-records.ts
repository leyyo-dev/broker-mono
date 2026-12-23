import { DeveloperError } from '@leyyo/core';
import { brokerEventLedgers } from '@leyyo/broker';
import {
  recordsEventLedger,
  type RecordsEventLedger,
  type RecordsEventLedgerOptions,
} from './records-event-ledger.ts';

/** Where the inbox of a broker keeps its events on the system records of `@leyyo/record`. */
export type BrokerInboxRecordsOptions = RecordsEventLedgerOptions;

/**
 * The setup of a broker's inbox on the system records of `@leyyo/record`:
 * `BrokerInboxRecords.create().configure({ store: 'main' }).attach()`; the consumers of the broker
 * `main` then drop the second copy of an event by the collection `broker.inbox` of the record
 * store `main`, shared by every pod and kept over restarts. The name is the broker's
 * (`brokerEventLedgers` keeps one ledger per broker), `main` by default.
 */
export class BrokerInboxRecords {
  private _options: BrokerInboxRecordsOptions | undefined;

  private constructor(private readonly _name: string) {}

  /** Starts the setup of the inbox of a broker, by its name (`main` by default). */
  static create(name = 'main'): BrokerInboxRecords {
    return new BrokerInboxRecords(name);
  }

  /**
   * Names the record store, the collection and the tuning of the expiry.
   * @throws {DeveloperError} `leyyo.broker.records.configured` when called twice.
   */
  configure(options: BrokerInboxRecordsOptions): this {
    if (this._options !== undefined) {
      throw new DeveloperError(
        'leyyo.broker.records.configured',
        `The inbox of the broker ${this._name} is configured`,
        {
          connection: this._name,
          fix: 'Call configure once per setup.',
        },
      );
    }
    this._options = options;
    return this;
  }

  /**
   * Attaches the ledger to its broker (`brokerEventLedgers.attach`), before the listeners
   * subscribe; it finds its record store at the first message.
   * @throws {DeveloperError} `leyyo.broker.records.not-configured` without `configure`,
   * `leyyo.broker.records.invalid-number` for an `expireEveryMs` below 1, and
   * `leyyo.broker.event-ledger-taken` for a broker that has a ledger.
   */
  attach(): RecordsEventLedger {
    const options = this._options;
    if (options === undefined) {
      throw new DeveloperError(
        'leyyo.broker.records.not-configured',
        `The inbox of the broker ${this._name} names no record store`,
        {
          connection: this._name,
          fix: `BrokerInboxRecords.create('${this._name}').configure({ store: 'main' }).attach()`,
        },
      );
    }
    const ledger = recordsEventLedger(options);
    brokerEventLedgers.attach(this._name, ledger);
    return ledger;
  }
}
