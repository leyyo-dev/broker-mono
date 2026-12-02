import {
  DeveloperError,
  stereotypes,
  type HookTransport,
  type HookAddOptions,
  testResets,
  messagingCommandTool,
} from '@leyyo/core';
import { BROKER_DEFAULT_NAME, type BrokerBase } from './base.ts';
import { BrokerRelayed } from './broker-relayed.ts';
import { brokerHooks, type BrokerHook } from './hooks.ts';
import { brokerRelay } from './relay.ts';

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
   * The broker of the name (`main` when none is given). In an isolated worker of `@leyyo/core` it
   * is a broker that stands for the main thread's broker of the name, whatever the worker
   * attached, and opens no connection: its `publish`, `publishMany`, `ensureTopics` and `replay`
   * run on the main thread (the relay of the broker), which answers `leyyo.broker.not-found` for a
   * name it has not; `connect`, `subscribe` and `native` throw `leyyo.broker.worker-call`.
   * @throws {DeveloperError} `leyyo.broker.not-found` when there is none (on the main thread).
   */
  get(name?: string): BrokerBase;
  /**
   * The broker of the name, or `undefined`. In an isolated worker it is the broker of `get`, which
   * stands for the main thread's broker of the name.
   */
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
  /**
   * Members only leyyo packages use.
   * @internal
   */
  readonly $leyyo: BrokerPoolLeyyo;
}

/**
 * The members of `BrokerPool` only leyyo packages use: its `$leyyo` view.
 * @internal
 */
interface BrokerPoolLeyyo {
  /** Remembers a setup until it is attached. */
  track(setup: object): void;

  /** Forgets a setup that was built outside the pool (`BrokerSetup.$leyyo.build()`). */
  untrack(setup: object): void;

  /**
   * Adds an attached broker.
   * @throws {DeveloperError} `leyyo.broker.duplicate-name`.
   */
  add(setup: object, broker: BrokerBase): void;

  /**
   * Attaches every setup left without `.attach()`, in the order they were created; the host calls
   * it before it opens the connections.
   */
  verify(): void;
}

/** The pool with the methods the package uses itself; not exported from the package. */
class BrokerPoolImpl implements BrokerPool {
  private _view: BrokerPoolLeyyo | undefined;

  /**
   * Members only leyyo packages use.
   * @internal
   */
  get $leyyo(): BrokerPoolLeyyo {
    this._view ??= {
      track: (setup) => {
        this._track(setup);
      },
      untrack: (setup) => {
        this._untrack(setup);
      },
      add: (setup, broker) => {
        this._add(setup, broker);
      },
      verify: () => {
        this._verify();
      },
    };
    return this._view;
  }

  private readonly _brokers = new Map<string, BrokerBase>();
  private readonly _pending = new Set<object>();
  /** The brokers of an isolated worker that stand for the main thread's, by name. */
  private readonly _relayed = new Map<string, BrokerBase>();

  get(name = BROKER_DEFAULT_NAME): BrokerBase {
    if (brokerRelay.isActive) {
      return this._relayedOf(name);
    }
    const found = this._brokers.get(name);
    if (found === undefined) {
      throw new DeveloperError('leyyo.broker.not-found', 'No broker of this name', {
        name,
        attached: [...this._brokers.keys()],
        hint: 'The pool holds only attached brokers, by name (main without one); they are attached at bootstrap at the latest.',
        fix: `Create the setup under this name, e.g. BrokerKafka.named('${name}').configure(...), or ask for a name that is attached (@Listener({ broker }), @Producer({ broker })); read it after bootstrap.`,
      });
    }
    return found;
  }

  find(name = BROKER_DEFAULT_NAME): BrokerBase | undefined {
    if (brokerRelay.isActive) {
      return this._relayedOf(name);
    }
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
    this._relayed.clear();
    brokerHooks.$testReset();
  }

  /**
   * The broker of an isolated worker that stands for the main thread's broker of the name, made
   * once per name: a worker opens no connection (common-1683).
   * @throws {DeveloperError} `leyyo.broker.invalid-name` for a name that is not kebab-case.
   */
  private _relayedOf(name: string): BrokerBase {
    let found = this._relayed.get(name);
    if (found === undefined) {
      found = new BrokerRelayed(name);
      this._relayed.set(name, found);
    }
    return found;
  }

  /** Remembers a setup until it is attached. */
  private _track(setup: object): void {
    this._pending.add(setup);
  }

  /** Forgets a setup that was built outside the pool (`BrokerSetup.$leyyo.build()`). */
  private _untrack(setup: object): void {
    this._pending.delete(setup);
  }

  /**
   * Adds an attached broker.
   * @throws {DeveloperError} `leyyo.broker.duplicate-name`.
   */
  private _add(setup: object, broker: BrokerBase): void {
    this._pending.delete(setup);
    if (this._brokers.has(broker.name)) {
      throw new DeveloperError(
        'leyyo.broker.duplicate-name',
        'A broker of this name is already attached',
        {
          name: broker.name,
          hint: 'Brokers are told apart by their names; a second one with the same name could not be found again.',
          fix: `Create the "${broker.name}" setup once, or give the second one another name: ${broker.constructor.name}.create('other-name').`,
        },
      );
    }
    this._brokers.set(broker.name, broker);
    stereotypes.$leyyo.mark(broker, 'broker', { sub: broker.tech });
  }

  /**
   * Attaches every setup left without `.attach()`, in the order they were created; the host calls
   * it before it opens the connections.
   */
  private _verify(): void {
    for (const setup of [...this._pending]) {
      (setup as { attach(): unknown }).attach();
    }
  }
}

/** The brokers of the process: `brokers.get('main')`. */
export const brokers: BrokerPool = new BrokerPoolImpl();

// The readers of every broker take the pause and resume of the hub, when HUB_MESSAGING_COMMANDS (of `@leyyo/app-hub`)
// names `broker` (leyyo/common-mono `docs/hooks.md`, section 7.4).
messagingCommandTool.register('broker', {
  pause: async (command) => {
    await Promise.all(brokers.list().map((b) => b.$leyyo.pauseReaders(command)));
  },
  resume: async (command) => {
    await Promise.all(brokers.list().map((b) => b.$leyyo.resumeReaders(command)));
  },
});

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.broker.brokers', () => {
  brokers.$testReset();
});
