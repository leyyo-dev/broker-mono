import {
  attachGuard,
  connections,
  DeveloperError,
  sourceSettings,
  type ConfigClass,
  type ConfigRef,
  HookSet,
  type HookTransport,
  type TransportHookOptions,
} from '@leyyo/core';
import type { BrokerHook } from './hooks.ts';
import { BROKER_DEFAULT_NAME, type BrokerBase, type BrokerSettings } from './base.ts';
import { brokers, type BrokerPoolImpl } from './pool.ts';

// The pool with the methods the package uses itself.
const brokerPool = brokers as BrokerPoolImpl;

/** Creates a broker from where its settings come from, its name and `.native(...)`. */
export type BrokerFactory<D extends BrokerBase, O extends object, C extends object, L> = (
  settings: BrokerSettings<O, C>,
  name: string,
  native: L | undefined,
) => D;

/**
 * What only the packages of leyyo use of a setup (`nam.1.6`).
 * @internal
 */
export interface BrokerSetupLeyyo<D extends BrokerBase> {
  /**
   * Creates the broker without adding it to the pool, for a package that owns it: no
   * `attachGuard`, no name in `brokers`; the package opens and closes it.
   * @throws {DeveloperError} `leyyo.broker.missing-options`, `leyyo.broker.no-config`,
   * `leyyo.broker.attached`.
   */
  build(): D;
}

/**
 * The setup of a broker: `.configure(...)` (required), `.native(...)`, `.optional()` and
 * `.hook(...)` (optional), `.attach()`. Each method but `.hook(...)` is called at most once; a setup is
 * attached once, and one left without `.attach()` is attached at the start. `L` is the type of the library's own
 * options.
 */
export class BrokerSetup<D extends BrokerBase, O extends object, C extends object = O, L = never> {
  private readonly _name: string;
  private readonly _create: BrokerFactory<D, O, C, L>;
  private readonly _own: ConfigClass<C> | undefined;
  private _given: { readonly value: O | ConfigRef<C> } | undefined;
  private _native: { readonly value: L } | undefined;
  private _hooks: HookSet<BrokerHook> | undefined;
  private _isUsed = false;
  private _isOptional = false;
  private _leyyo: BrokerSetupLeyyo<D> | undefined;

  /**
   * Takes the name given to `create`, how the broker is made and the driver's own config class
   * (none for a driver without one).
   */
  constructor(
    name: string | undefined,
    create: BrokerFactory<D, O, C, L>,
    own: ConfigClass<C> | undefined,
  ) {
    this._name = name ?? BROKER_DEFAULT_NAME;
    this._create = create;
    this._own = own;
    attachGuard.check({
      kind: 'broker',
      name: this._name,
      owner: '@leyyo/broker',
      skipCreator: true,
    });
    brokerPool.track(this);
  }

  /**
   * The settings of the broker: its options (`{ brokers, retries }`), or its config, read at
   * bootstrap from the environment and the config files: the FQN token (`BROKER_KAFKA_CONFIG`), the
   * config class, or an arrow returning it. A broker named other than `main` reads
   * `<PREFIX>_<NAME>_*` (`BROKER_KAFKA_EVENTS_BROKERS`).
   * @throws {DeveloperError} `leyyo.broker.repeated-option`, `leyyo.broker.attached`.
   */
  configure(value: O | ConfigRef<C>): this {
    this._assertOpen();
    this._assertOnce(this._given, 'configure');
    this._given = { value };
    return this;
  }

  /**
   * The library's own options, which no environment variable carries (TLS objects, credentials,
   * timeouts of the client). Leyyo's own settings win over them; the driver says which.
   * @throws {DeveloperError} `leyyo.broker.repeated-option`, `leyyo.broker.attached`.
   */
  native(options: L): this {
    this._assertOpen();
    this._assertOnce(this._native, 'native');
    this._native = { value: options };
    return this;
  }

  /**
   * Makes the broker optional: the application starts without it. When it cannot open, it is
   * logged once as down and tried again in the background; its publishes fail at once with
   * `BrokerUnavailableError` until it is back, and its listeners subscribe once it is back. Every
   * broker is required otherwise.
   * @throws {DeveloperError} `leyyo.broker.repeated-option`, `leyyo.broker.attached`.
   */
  optional(): this {
    this._assertOpen();
    this._assertOnce(this._isOptional ? true : undefined, 'optional');
    this._isOptional = true;
    connections.markOptional('broker', this._name);
    return this;
  }

  /**
   * A hook of this broker only, told when it opens and closes: an object of `BrokerHook`, or a
   * transport whose `send` takes the events on `broker.opened` and `broker.closed`. Unlike the
   * other methods it may be called several times; each call adds a hook. A broker with hooks of
   * its own sends only to them, not to those of `brokers.hook(...)` or of every data source,
   * unless one of those was attached with `override` (`docs/hooks.md` of leyyo/common-mono,
   * section 1.1). With a `digestKey`, secrets of the config go out as digests. Only the
   * application attaches.
   * @throws {DeveloperError} `leyyo.broker.attached`, `leyyo.core.pool.attach-in-construction`,
   * `leyyo.core.pool.attach-from-package`.
   */
  hook(value: BrokerHook | HookTransport, options?: TransportHookOptions): this {
    this._assertOpen();
    this._hooks ??= new HookSet<BrokerHook>('broker', '@leyyo/broker');
    this._hooks.add(value, options);
    return this;
  }

  /**
   * Creates the broker and adds it to the pool; it opens at bootstrap.
   * @throws {DeveloperError} `leyyo.core.pool.attach-in-construction`,
   * `leyyo.core.pool.attach-from-package` (`attachGuard`), `leyyo.broker.missing-options` without
   * `.configure(...)`, `leyyo.broker.no-config`, `leyyo.broker.attached`,
   * `leyyo.broker.duplicate-name` and the checks of the broker.
   */
  attach(): D {
    this._assertOpen();
    attachGuard.check({ kind: 'broker', name: this._name, owner: '@leyyo/broker' });
    const broker = this._build();
    brokerPool.add(this, broker);
    return broker;
  }

  /**
   * The view of the setup for the packages of leyyo.
   * @internal
   */
  get $leyyo(): BrokerSetupLeyyo<D> {
    this._leyyo ??= {
      build: () => {
        this._assertOpen();
        const broker = this._build();
        brokerPool.untrack(this);
        return broker;
      },
    };
    return this._leyyo;
  }

  /** Creates the broker from what the setup was given. */
  private _build(): D {
    if (this._given === undefined) {
      throw new DeveloperError(
        'leyyo.broker.missing-options',
        'A broker setup needs .configure(...) before .attach()',
        {
          name: this._name,
          method: 'configure',
          hint: 'A broker takes its options from code or its config section from .configure(...); without it there is nothing to connect with.',
          fix: `Call .configure(...) on the "${this._name}" setup: give its options, e.g. .configure({ brokers: ['localhost:9092'] }), or its config, e.g. .configure(BROKER_KAFKA_CONFIG).`,
        },
      );
    }
    this._isUsed = true;
    const settings = sourceSettings.of(
      this._given.value,
      this._own,
      { area: 'broker', name: this._name },
      BROKER_DEFAULT_NAME,
    );
    const built = this._create(settings, this._name, this._native?.value);
    if (this._hooks !== undefined) {
      built.$leyyo.setHooks(this._hooks);
    }
    return built;
  }

  private _assertOnce(value: unknown, method: string): void {
    if (value !== undefined) {
      throw new DeveloperError(
        'leyyo.broker.repeated-option',
        `.${method}() can be called once on a broker setup`,
        {
          name: this._name,
          method,
          hint: 'Each setup method but .hook(...) sets one thing once; a second call would silently replace the first.',
          fix: `Keep one .${method}(...) call on the "${this._name}" setup and merge what the calls gave into it.`,
        },
      );
    }
  }

  private _assertOpen(): void {
    if (this._isUsed) {
      throw new DeveloperError(
        'leyyo.broker.attached',
        'This broker setup is already attached; create a new one',
        {
          name: this._name,
          hint: 'A setup builds its broker once, when it is attached; later calls on it would not reach the broker.',
          fix: 'Call .configure(...), .native(...) and .hook(...) before .attach(), or leave .attach() out; for another broker create a new setup with its own name.',
        },
      );
    }
  }
}
