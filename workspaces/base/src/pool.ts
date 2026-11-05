import { DeveloperError, stereotypes } from '@leyyo/core';
import type { Broker } from './broker.ts';

declare module '@leyyo/core' {
  interface StereotypeMap {
    broker: true;
  }
}

// The registry is global and tests load the package again, so it is defined once.
if (!stereotypes.has('broker')) {
  stereotypes.define('broker', {
    description: 'A connection to a message broker; the driver is its sub-kind',
  });
}

/** The brokers of the process, by name. */
export interface BrokerPool {
  /**
   * The broker of the name (`default` when none is given).
   * @throws {DeveloperError} `leyyo.broker.not-found` when there is none.
   */
  get(name?: string): Broker;
  /** The broker of the name, or `undefined`. */
  find(name?: string): Broker | undefined;
  /** Every broker, in the order they were attached. */
  list(): Broker[];
  /** Only for tests: forgets every broker and setup without closing them. */
  $testReset(): void;
}

/** The pool with the methods the package uses itself; not exported from the package. */
export class BrokerPoolImpl implements BrokerPool {
  private readonly _brokers = new Map<string, Broker>();
  private readonly _pending = new Set<object>();

  get(name = 'default'): Broker {
    const found = this._brokers.get(name);
    if (found === undefined) {
      throw new DeveloperError('leyyo.broker.not-found', 'No broker of this name', {
        name,
      });
    }
    return found;
  }

  find(name = 'default'): Broker | undefined {
    return this._brokers.get(name);
  }

  list(): Broker[] {
    return [...this._brokers.values()];
  }

  $testReset(): void {
    this._brokers.clear();
    this._pending.clear();
  }

  /** Remembers a setup until it is attached. */
  track(setup: object): void {
    this._pending.add(setup);
  }

  /**
   * Adds an attached broker.
   * @throws {DeveloperError} `leyyo.broker.duplicate-name`.
   */
  add(setup: object, broker: Broker): void {
    this._pending.delete(setup);
    if (this._brokers.has(broker.name)) {
      throw new DeveloperError(
        'leyyo.broker.duplicate-name',
        'A broker of this name is already attached',
        { name: broker.name },
      );
    }
    this._brokers.set(broker.name, broker);
    stereotypes.$leyyo.mark(broker, 'broker', { sub: broker.tech });
  }

  /**
   * Stops the start when a setup was created and never attached.
   * @throws {DeveloperError} `leyyo.broker.not-attached`.
   */
  verify(): void {
    if (this._pending.size > 0) {
      throw new DeveloperError(
        'leyyo.broker.not-attached',
        'A broker setup was created but never attached',
        { count: this._pending.size },
      );
    }
  }
}

/** The brokers of the process: `brokers.get('main')`. */
export const brokers: BrokerPool = new BrokerPoolImpl();
