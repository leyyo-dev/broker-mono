import { DeveloperError } from '@leyyo/core';
import { createMemoryEventLedger, type BrokerEventLedger } from './event-ledger.ts';

/**
 * The event ledgers (the inboxes) a service attached to its brokers, by the name of the broker
 * (broker-433): the place of a store of the service's own, shared by its pods, next to the two
 * the base makes itself (a cache connection named by `eventLedger`, else the memory of the
 * process). A broker asks for the ledger of its name once, at its first subscribe, so a ledger is
 * attached at start, before the listeners subscribe.
 */
export interface BrokerEventLedgers {
  /**
   * Attaches the ledger of the broker `name`; it wins over `eventLedger` (a cache) of that broker.
   * Only the application attaches (or the setup of a backend package on its behalf).
   * @throws {DeveloperError} `leyyo.broker.event-ledger-taken` for a broker that has one.
   */
  attach(name: string, ledger: BrokerEventLedger): BrokerEventLedger;
  /**
   * Attaches a memory ledger to the broker `name` (`main` by default): the events of one process,
   * lost when it stops, also when a cache is named for every broker (`BROKER_EVENT_LEDGER`).
   * @throws {DeveloperError} `leyyo.broker.event-ledger-taken` for a broker that has one.
   */
  attachMemory(name?: string): BrokerEventLedger;
  /** The ledger attached to the broker `name`, else `undefined`. */
  find(name: string): BrokerEventLedger | undefined;
  /** The names of the brokers with an attached ledger. */
  names(): readonly string[];
  /** Forgets every attached ledger. Only for tests. */
  $testReset(): void;
}

class BrokerEventLedgersImpl implements BrokerEventLedgers {
  private readonly _ledgers = new Map<string, BrokerEventLedger>();

  attach(name: string, ledger: BrokerEventLedger): BrokerEventLedger {
    if (this._ledgers.has(name)) {
      throw new DeveloperError(
        'leyyo.broker.event-ledger-taken',
        `The broker ${name} has an event ledger attached already`,
        {
          connection: name,
          hint: 'A broker keeps the events of its listeners in one ledger; a second one would split them, and a copy could run once per ledger.',
          fix: `Attach one ledger to the broker ${name}, at start; for another broker pass its name: brokerEventLedgers.attach('<broker>', ledger).`,
        },
      );
    }
    this._ledgers.set(name, ledger);
    return ledger;
  }

  attachMemory(name = 'main'): BrokerEventLedger {
    return this.attach(name, createMemoryEventLedger());
  }

  find(name: string): BrokerEventLedger | undefined {
    return this._ledgers.get(name);
  }

  names(): readonly string[] {
    return [...this._ledgers.keys()];
  }

  $testReset(): void {
    this._ledgers.clear();
  }
}

/** The event ledgers attached to the brokers of the process. */
export const brokerEventLedgers: BrokerEventLedgers = new BrokerEventLedgersImpl();
