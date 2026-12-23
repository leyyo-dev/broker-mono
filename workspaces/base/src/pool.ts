import {
  DataSourcePoolImpl,
  DeveloperError,
  stereotypes,
  messagingCommandTool,
  messagingHookTool,
  type DataSourcePool,
  type MessagingEndpointInput,
} from '@leyyo/core';
import { BROKER_DEFAULT_NAME, type BrokerBase } from './base.ts';
import { BrokerRelayed } from './broker-relayed.ts';
import { brokerEventLedgers } from './event-ledgers.ts';
import { brokerPayloadChecks } from './payload-check.ts';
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

/**
 * The brokers of the process, by name (the pool of `@leyyo/core`). In an isolated worker of
 * `@leyyo/core`, `get(name)` and `find(name)` give a broker that stands for the main thread's
 * broker of the name, whatever the worker attached, and opens no connection: its `publish`,
 * `publishMany`, `ensureTopics` and `replay` run on the main thread (the relay of the broker), which
 * answers `leyyo.broker.not-found` for a name it has not; `connect`, `subscribe` and `native` throw
 * `leyyo.broker.worker-call`. On the main thread `get` throws `leyyo.broker.not-found` when there is
 * none. `hook(...)` takes a `BrokerHook` or a transport of `broker.opened` and `broker.closed`. A
 * read attaches the setups left without `.attach()` first.
 */
export type BrokerPool = DataSourcePool<BrokerBase, BrokerHook>;

/** The pool with the relayed brokers of an isolated worker; not exported from the package. */
class BrokerPoolImpl extends DataSourcePoolImpl<BrokerBase, BrokerHook> {
  /** The brokers of an isolated worker that stand for the main thread's, by name. */
  private readonly _relayed = new Map<string, BrokerBase>();

  constructor() {
    super({
      hooks: brokerHooks,
      resetKey: 'leyyo.broker.brokers',
      onAdd: (broker) => {
        stereotypes.$leyyo.mark(broker, 'broker', { sub: broker.tech });
      },
      errors: {
        notFound: (name, attached) =>
          new DeveloperError('leyyo.broker.not-found', 'No broker of this name', {
            name,
            attached: [...attached],
            hint: 'The pool holds only attached brokers, by name (main without one); they are attached at bootstrap at the latest.',
            fix: `Create the setup under this name, e.g. BrokerKafka.named('${name}').configure(...), or ask for a name that is attached (@Listener({ broker }), @Producer({ broker })); read it after bootstrap.`,
          }),
        duplicateName: (broker) =>
          new DeveloperError(
            'leyyo.broker.duplicate-name',
            'A broker of this name is already attached',
            {
              name: broker.name,
              hint: 'Brokers are told apart by their names; a second one with the same name could not be found again.',
              fix: `Create the "${broker.name}" setup once, or give the second one another name: ${broker.constructor.name}.create('other-name').`,
            },
          ),
      },
    });
  }

  /**
   * The endpoints of the attached brokers, for a hook attached after they were declared
   * (`messagingHookTool.registerSource`); it attaches no setup left without `.attach()`.
   */
  endpoints(): MessagingEndpointInput[] {
    return this.$leyyo.attached().flatMap((b) => b.$leyyo.endpoints());
  }

  /** The broker of the name; `get` reads it too. In a worker, the relayed one. */
  override find(name = BROKER_DEFAULT_NAME): BrokerBase | undefined {
    if (brokerRelay.isActive) {
      return this._relayedOf(name);
    }
    return super.find(name);
  }

  override $testReset(): void {
    this._relayed.clear();
    brokerEventLedgers.$testReset();
    brokerPayloadChecks.$testReset();
    super.$testReset();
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
}

const brokerPool = new BrokerPoolImpl();

/** The brokers of the process: `brokers.get('main')`. */
export const brokers: BrokerPool = brokerPool;

// A hook attached after the consumers subscribed and the producers were declared reads them again
// from the brokers, which keep them anyway; without a hook nothing is read (leyyo/common-mono
// `docs/hooks.md`, section 7.1).
messagingHookTool.registerSource(brokerHooks, () => brokerPool.endpoints());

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
