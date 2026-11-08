import {
  DeveloperError,
  stereotypes,
  type HookTransport,
  type HookAddOptions,
  testResets,
} from '@leyyo/core';
import { BROKER_DEFAULT_NAME, type BrokerBase } from './base.ts';
import { brokerHooks, type BrokerHook } from './hooks.ts';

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
   * The broker of the name (`main` when none is given).
   * @throws {DeveloperError} `leyyo.broker.not-found` when there is none.
   */
  get(name?: string): BrokerBase;
  /** The broker of the name, or `undefined`. */
  find(name?: string): BrokerBase | undefined;
  /** Every broker, in the order they were attached. */
  list(): BrokerBase[];
  /**
   * Attaches a hook of the broker area (leyyo/common-mono's `docs/hooks.md`): a `BrokerHook`, or a
   * transport whose `send` takes `broker.opened` and `broker.closed`. Every broker tells every hook
   * when it opens and when it closes; secrets of its config go out digested with
   * `options.digestKey`, or are left out without it. A broker with hooks of its own (`.hook(...)`
   * of its setup) skips this one, unless it was attached with `override`, which replaces them.
   * Only the application attaches.
   * @throws {DeveloperError} `leyyo.core.pool.attach-in-construction`,
   * `leyyo.core.pool.attach-from-package`.
   */
  hook(hookOrTransport: BrokerHook | HookTransport, options?: HookAddOptions): void;
  /** Only for tests: forgets every broker, setup and hook without closing them. */
  $testReset(): void;
}

/** The pool with the methods the package uses itself; not exported from the package. */
export class BrokerPoolImpl implements BrokerPool {
  private readonly _brokers = new Map<string, BrokerBase>();
  private readonly _pending = new Set<object>();

  get(name = BROKER_DEFAULT_NAME): BrokerBase {
    const found = this._brokers.get(name);
    if (found === undefined) {
      throw new DeveloperError('leyyo.broker.not-found', 'No broker of this name', {
        name,
      });
    }
    return found;
  }

  find(name = BROKER_DEFAULT_NAME): BrokerBase | undefined {
    return this._brokers.get(name);
  }

  list(): BrokerBase[] {
    return [...this._brokers.values()];
  }

  hook(hookOrTransport: BrokerHook | HookTransport, options?: HookAddOptions): void {
    brokerHooks.add(hookOrTransport, options);
  }

  $testReset(): void {
    this._brokers.clear();
    this._pending.clear();
    brokerHooks.$testReset();
  }

  /** Remembers a setup until it is attached. */
  track(setup: object): void {
    this._pending.add(setup);
  }

  /** Forgets a setup that was built outside the pool (`BrokerSetup.$leyyo.build()`). */
  untrack(setup: object): void {
    this._pending.delete(setup);
  }

  /**
   * Adds an attached broker.
   * @throws {DeveloperError} `leyyo.broker.duplicate-name`.
   */
  add(setup: object, broker: BrokerBase): void {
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

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.broker.brokers', () => {
  brokers.$testReset();
});
