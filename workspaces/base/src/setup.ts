import { attachGuard, DeveloperError } from '@leyyo/core';
import type { Broker, BrokerOptions } from './broker.ts';
import { brokers, type BrokerPoolImpl } from './pool.ts';

// The pool with the methods the package uses itself.
const brokerPool = brokers as BrokerPoolImpl;

/** Options a broker setup collects, by setup method. */
export interface BrokerSetupOptions {
  readonly broker?: BrokerOptions;
}

/** Creates the broker from the collected options; a driver passes a closure over its constructor. */
export type BrokerFactory<C extends Broker, O extends BrokerSetupOptions> = (
  options: Readonly<Partial<O>>,
  name: string | undefined,
) => C;

/**
 * The setup of a broker: `.broker(...)`, the driver's own method, `.attach()`. Each
 * method is called at most once; a setup is attached once, and one never attached stops the start.
 */
export class BrokerSetup<C extends Broker, O extends BrokerSetupOptions = BrokerSetupOptions> {
  private readonly _name: string | undefined;
  private readonly _create: BrokerFactory<C, O>;
  private readonly _options: Partial<O> = {};
  private _isUsed = false;

  /** Takes the name given to `create` and how the broker is made. */
  constructor(name: string | undefined, create: BrokerFactory<C, O>) {
    this._name = name;
    this._create = create;
    brokerPool.track(this);
  }

  /** The Leyyo options every broker takes. */
  broker(options: BrokerOptions): this {
    return this.set('broker', options);
  }

  /**
   * Creates the broker and adds it to the pool; it opens at bootstrap.
   * @throws {DeveloperError} `leyyo.core.pool.attach-in-construction`,
   * `leyyo.core.pool.attach-from-package` (`attachGuard`), `leyyo.broker.attached`, `leyyo.broker.duplicate-name` and the checks
   * of the broker.
   */
  attach(): C {
    this._assertOpen();
    attachGuard.check({ kind: 'broker', name: this._name ?? 'default', owner: '@leyyo/broker' });
    this._isUsed = true;
    const broker = this._create(this._options, this._name);
    brokerPool.add(this, broker);
    return broker;
  }

  /**
   * Stores the options of one setup method.
   * @throws {DeveloperError} `leyyo.broker.repeated-option`, `leyyo.broker.attached`.
   */
  protected set<K extends keyof O>(key: K, value: O[K]): this {
    this._assertOpen();
    if (Object.hasOwn(this._options, key)) {
      throw new DeveloperError(
        'leyyo.broker.repeated-option',
        `.${String(key)}() can be called once on a broker setup`,
        { method: String(key) },
      );
    }
    this._options[key] = value;
    return this;
  }

  private _assertOpen(): void {
    if (this._isUsed) {
      throw new DeveloperError(
        'leyyo.broker.attached',
        'This broker setup is already attached; create a new one',
      );
    }
  }
}
