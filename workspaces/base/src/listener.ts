import {
  builtin,
  CALL_REQUEST,
  compileHandler,
  connections,
  container as globalContainer,
  defineEndpoint,
  defineHost,
  DeveloperError,
  lazyFqnOf,
  lazyHost,
  lazyRecords,
  logger,
  messagingPolicyTool,
  nameOf,
  registry,
  setupError,
  stereotypes,
  token,
  type AnyClass,
  type CompileOptions,
  type HandlerPlan,
  type LazyEntryLike,
  type LazyHost,
  type LazyRecord,
  type MessagingTarget,
  testResets,
} from '@leyyo/core';
import type { BrokerMessage, SubscribeOptions, Subscription } from './base.ts';
import { BrokerUnavailableError } from './errors/broker-unavailable.error.ts';
import { brokers } from './pool.ts';

const log = logger.named('leyyo.broker.ListenerPool');

/** A listener of an optional broker that is down, subscribed once the broker is back. */
interface WaitingListener {
  /** The class name of a decorated listener, the FQN of a lazy one. */
  readonly name: string;
  readonly broker: string;
  readonly options: SubscribeOptions;
}

/** The methods of a listener class, compiled: the plan of each topic it handles. */
interface CompiledListener {
  readonly plans: ReadonlyMap<string, HandlerPlan>;
  readonly targets: readonly MessagingTarget[];
}

/**
 * A lazy listener, its class loaded on its first message: declared with `listeners.lazy`, or a
 * class of `@Lazy()` known from its record (`src/leyyo.lazy.gen.ts` of `leyyo gen`).
 */
interface LazyListener {
  readonly options: LazyListenerOptions;
  readonly host: LazyHost<CompiledListener>;
  /**
   * Known from its record: its class keeps the declaration (`@Listener`, `@OnEvent`), compared with
   * the record when it loads; one of `listeners.lazy` declares nothing on its class.
   */
  readonly isRecorded: boolean;
  /** The compile options of `prepare`, which the load of the class uses. */
  compile: CompileOptions;
}

/** Options of `@Listener`; they hold for every event of the class. */
export interface ListenerOptions {
  /** The broker it listens on; `main` when left out. */
  readonly broker?: string;
  /**
   * The purpose of its consumer group, `<service>.<purpose>`; the class name in kebab-case without
   * `Listener` when left out (`OrderBillingListener` → `order-billing`).
   */
  readonly purpose?: string;
  /** Every instance receives every message (e.g. clearing a local cache): one group per instance. */
  readonly isBroadcast?: boolean;
  /** A new group starts at the oldest message instead of the newest. */
  readonly fromBeginning?: boolean;
  /** Tries before the dead letters; the broker's `retries` by default. */
  readonly retries?: number;
  /** The wait before the first new try, doubled every time; the broker's `retryDelayMs` by default. */
  readonly retryDelayMs?: number;
  /** The longest wait between two tries; the broker's `retryMaxDelayMs` by default. */
  readonly retryMaxDelayMs?: number;
  /**
   * How long one try of a method may take; the broker's `handlerTimeoutMs` by default. When it
   * passes, `ctx.get(EVENT_MESSAGE).signal` is aborted; a method honours it.
   */
  readonly handlerTimeoutMs?: number;
  /** How long a timed-out try may take to end; the broker's `handlerGraceMs` by default. */
  readonly handlerGraceMs?: number;
}

/**
 * Options of `listeners.lazy`: those of `@Listener` and the topics its `@OnEvent` methods handle,
 * read at start without importing the class (its one declaration).
 */
export interface LazyListenerOptions extends ListenerOptions {
  /**
   * The topics, by name or by their policy, subscribed at start; each is handled by the `@OnEvent`
   * method of the class that names it, and the class names no other.
   */
  readonly topics: readonly MessagingTarget[];
}

/**
 * The `data` of a listener's record (kind `listener`), as `leyyo gen` writes it from the class: the
 * options of `@Listener` and, per `@OnEvent`, the method and its topics, sorted by member and
 * then by topics. The area builds the same from a loaded class to compare it with the record.
 */
interface ListenerRecordData {
  readonly options: ListenerOptions;
  readonly methods: readonly {
    readonly member: string;
    readonly args: readonly MessagingTarget[];
  }[];
}

/** The message a listener method handles: `ctx.get(EVENT_MESSAGE)` for its key and headers. */
export const EVENT_MESSAGE = token<BrokerMessage>('leyyo.broker.EventMessage');

declare module '@leyyo/core' {
  interface StereotypeMap {
    listener: true;
  }
}

// The registry is global and tests load the package again, so it is defined once.
if (!stereotypes.has('listener')) {
  stereotypes.define('listener', {
    description: 'A class that handles events of a broker',
    suffix: 'listener',
    overrides: ['service', 'host'],
  });
}

const listenerDef = builtin('leyyo.broker.Listener', () =>
  defineHost<ListenerOptions | undefined>({
    fqn: 'leyyo.broker.Listener',
    context: 'event',
    stereotype: 'listener',
  }),
);

const onEventDef = builtin('leyyo.broker.OnEvent', () =>
  defineEndpoint<readonly MessagingTarget[]>({
    fqn: 'leyyo.broker.OnEvent',
    context: 'event',
    validate: (topics) => {
      if (topics.length === 0) {
        throw new DeveloperError('leyyo.broker.no-topics', '@OnEvent takes at least one topic', {
          hint: 'An @OnEvent method is subscribed to the topics it names; without one it would never run.',
          fix: "Name the topics it handles: @OnEvent('orders.order-created'), or @OnEvent('orders.order-created', 'orders.order-updated').",
        });
      }
    },
  }),
);

/**
 * A class whose `@OnEvent` methods handle the events of a broker, the event side of a controller.
 * Its methods share one consumer group; listeners are injectable. Marked `@Lazy()` as well, it is
 * subscribed at start from its record (`leyyo gen`) and its file loads on its first message.
 * ```ts
 * @Listener({ purpose: 'billing' })
 * export class OrderListener {
 *   @OnEvent('orders.order-created')
 *   @Input(OrderCreatedDto)
 *   async created(data: OrderCreatedDto): Promise<void> { ... }
 * }
 * ```
 */
export const Listener = listenerDef.factory((options?: ListenerOptions) =>
  listenerDef.decorate(options),
);

/**
 * A method of a `@Listener` that handles the messages of a topic (or several). The data goes
 * through `@Input` first; data that does not pass it goes to the dead letters without retries.
 * A topic may be given by its policy (`MessagingPolicy` of `@leyyo/core`):
 * `@OnEvent(OrderCreated)`; a service outside its readers is refused at bootstrap.
 */
export const OnEvent = onEventDef.factory((topic: MessagingTarget, ...more: MessagingTarget[]) =>
  onEventDef.decorate([topic, ...more]),
);

/** Options of `listeners.mount`. */
export interface ListenerMountOptions extends CompileOptions {
  /**
   * The listener classes; by default every `@Listener` class of `container` (the global one by
   * default), so an application with its own `classes` mounts only its own listeners.
   */
  readonly listeners?: readonly AnyClass[];
}

/** The listeners of the process: subscribed once, after the brokers are open. */
export interface ListenerPool {
  /**
   * Compiles the listener methods, before any broker opens: each class becomes an inbound user of
   * its broker (`use(cls, 'inbound')` of `@leyyo/core`), so the broker opens at start, and
   * `mount` subscribes it. The listeners of a broker whose listeners are off (`listeners: false`,
   * `BROKER_<DRIVER>_LISTENERS=off`, `BROKER_LISTENERS=off`) are held back instead, logged once at
   * `info`, until `start`. `BrokerHost` calls it at bootstrap.
   * @throws {DeveloperError} `leyyo.broker.duplicate-topic`, `leyyo.broker.not-found`,
   * `leyyo.core.connections.inbound-on-outbound` for a listener of an outbound driver, and the
   * checks of `compileHandler`; for a lazy listener `leyyo.broker.lazy-without-unit` when no unit
   * lists its FQN, and `leyyo.broker.lazy-declared-twice` for its class imported before the start
   * with options on `@Listener`; `leyyo.broker.duplicate-listener` for a class of `@Lazy()` with a
   * record that `listeners.lazy` declares too, and `leyyo.broker.no-topics` for a record without a
   * topic.
   *
   * A class of `@Lazy()` with a record (`lazyRecords.of('listener')`, registered by
   * `src/leyyo.lazy.gen.ts`) subscribes from the record, importing nothing, and loads on its first
   * message; its class is compared with the record then (`lazyRecords.verify`: a stale record is a
   * developer warning, and a message of a recorded topic its class no longer handles fails, to the
   * dead letters). One already loaded at start (`LEYYO_LAZY=off`, or imported by other code) is
   * mounted as an eager listener, from its class, and compared with its record there.
   */
  prepare(options?: ListenerMountOptions): void;
  /**
   * Declares a lazy listener: a listener known by the FQN of its class (or its `lazyEntry` handle),
   * whose consumer connects and subscribes at start like any listener (an inbound user of its
   * broker), while its file is imported only when its first message comes. The FQN is an entry of
   * a unit (`defineUnit` of `@leyyo/core`), loaded through the catalog into the application's
   * container; the class has `@Fqn(fqn)`, `@Listener()` without options and an `@OnEvent` method
   * for each declared topic. A load that fails fails that message, which goes through the retries
   * and the dead letters like any failure, and the next message loads again; the consumer never
   * stops for it. A class mounted with `@Listener` alone stays eager. Called before the
   * application starts (where the units are defined). A class marked `@Lazy()` needs no call: its
   * record (`leyyo gen`) declares it, with the options on its class (`prepare`).
   * ```ts
   * listeners.lazy('velo.reports.ReportListener', { topics: ['orders.order-created'], purpose: 'reports' });
   * ```
   * @throws {DeveloperError} `leyyo.broker.invalid-listener` for a malformed FQN,
   * `leyyo.broker.no-topics`, `leyyo.broker.duplicate-listener` for an FQN declared already,
   * `leyyo.broker.lazy-after-start` once the listeners were prepared.
   */
  lazy(entry: LazyEntryLike, options: LazyListenerOptions): void;
  /**
   * Subscribes each prepared class with its topics (`prepare` runs first, with these options, when
   * nothing was prepared); the class becomes a user of its broker. A listener of an optional
   * broker that is down waits for it (`mountWaiting`). `BrokerHost` calls it at bootstrap.
   * @throws {DeveloperError} the checks of `prepare` and of `subscribe`.
   */
  mount(options?: ListenerMountOptions): Promise<void>;
  /**
   * Starts the listeners held back at start (`prepare`), of one broker or of all; their broker
   * opens when it is not open yet. A listener of an optional broker that is down waits for it.
   * Called by the application (a command, a hub message) when the pod should take messages.
   * @throws {Error} what `subscribe` throws for a required broker.
   */
  start(broker?: string): Promise<void>;
  /** The listener classes held back at start, of one broker or of all, not started yet. */
  held(broker?: string): readonly string[];
  /**
   * Subscribes the listeners of an optional broker that was down when they were mounted;
   * `BrokerHost` calls it once the broker is back. A listener whose broker is still down keeps
   * waiting.
   */
  mountWaiting(broker: string): Promise<void>;
  /** Stops every subscription; `BrokerHost` calls it at shutdown, before the brokers close. */
  stop(): Promise<void>;
  /** The running subscriptions, one per listener class. */
  list(): Subscription[];
  /**
   * Only for tests: forgets the subscriptions, the prepared, held and waiting listeners without
   * stopping them.
   */
  $testReset(): void;
}

class ListenerPoolImpl implements ListenerPool {
  private readonly _subscriptions: Subscription[] = [];
  private readonly _waiting: WaitingListener[] = [];
  /** The listeners `prepare` compiled for `mount`. */
  private _prepared: WaitingListener[] | undefined;
  /** The listeners held back at start, until `start`. */
  private readonly _held: WaitingListener[] = [];
  /** The lazy listeners declared (`lazy`), by FQN; prepared with the others. */
  private readonly _lazy = new Map<string, LazyListener>();
  /** Whether `prepare` ran; a lazy listener declared later would never subscribe. */
  private _isPrepared = false;

  lazy(entry: LazyEntryLike, options: LazyListenerOptions): void {
    const host = this._lazyHost(entry);
    const fqn = host.fqn;
    if (options.topics.length === 0) {
      throw new DeveloperError(
        'leyyo.broker.no-topics',
        'listeners.lazy takes at least one topic',
        {
          listener: fqn,
          hint: 'A lazy listener is subscribed at start to the topics it declares, before its class is loaded; without one it would never run.',
          fix: `listeners.lazy('${fqn}', { topics: ['orders.order-created'] }).`,
        },
      );
    }
    if (this._isPrepared) {
      throw new DeveloperError(
        'leyyo.broker.lazy-after-start',
        `The lazy listener ${fqn} is declared after the listeners were prepared`,
        {
          listener: fqn,
          hint: 'Listeners subscribe once, when the brokers open at bootstrap; a listener declared later would never subscribe.',
          fix: `Call listeners.lazy('${fqn}', { ... }) where the units are defined, before the application starts.`,
        },
      );
    }
    if (this._lazy.has(fqn)) {
      throw new DeveloperError(
        'leyyo.broker.duplicate-listener',
        `The lazy listener ${fqn} is declared twice`,
        {
          listener: fqn,
          hint: 'A lazy listener is known by its FQN and has one consumer, so it is declared once.',
          fix: `Declare ${fqn} once with listeners.lazy('${fqn}', { ... }), with all its topics.`,
        },
      );
    }
    this._lazy.set(fqn, { options, host, isRecorded: false, compile: {} });
  }

  prepare(options: ListenerMountOptions = {}): void {
    const {
      container = globalContainer,
      listeners = container.classesBy(listenerDef),
      ...compile
    } = options;
    this._isPrepared = true;
    const records = new Map<string, LazyRecord>();
    for (const record of lazyRecords.of('listener')) {
      if (this._lazy.get(record.fqn)?.isRecorded === false) {
        throw setupError(
          'leyyo.broker.duplicate-listener',
          `The listener ${record.fqn} is marked @Lazy() and declared with listeners.lazy as well`,
          {
            listener: record.fqn,
            file: record.file,
            hint: 'A listener is known by its FQN and has one consumer, so it has one declaration: the record leyyo gen wrote of its @Lazy() class, or listeners.lazy.',
            fix: `Keep @Lazy() on the class and remove listeners.lazy('${record.fqn}', { ... }), or the other way round.`,
          },
        );
      }
      records.set(record.fqn, record);
    }
    const entries: WaitingListener[] = [];
    for (const cls of listeners) {
      const fqn = nameOf(cls);
      const declared = this._lazy.get(fqn);
      if (declared !== undefined && !declared.isRecorded) {
        // A lazy listener's class imported before the start (by other code): its declaration is
        // still the lazy one, and the class may declare nothing.
        this._checkLazyClass(cls, fqn);
        continue;
      }
      if (records.delete(fqn)) {
        // A class of `@Lazy()` loaded at start (core warns of it, unless `LEYYO_LAZY=off`) is
        // mounted as an eager one, from its class; its record is only compared with the class.
        this._lazy.delete(fqn);
        lazyRecords.verify(fqn, this._recordDataOf(cls));
      }
      entries.push(this._prepare(cls, { ...compile, container }));
    }
    // The classes of `@Lazy()` not loaded: subscribed from their records, importing nothing.
    for (const record of records.values()) {
      this._lazy.set(record.fqn, this._fromRecord(record));
    }
    for (const [fqn, declared] of this._lazy) {
      declared.host.check();
      declared.compile = { ...compile, container };
      entries.push(this._prepareLazy(fqn, declared));
    }
    const prepared: WaitingListener[] = [];
    const held = new Map<string, string[]>();
    for (const entry of entries) {
      // The class listens on the broker (`usedBy` of /infra/ready); an inbound user opens it at
      // start.
      const connection = connections.find('broker', entry.broker);
      if (brokers.get(entry.broker).$leyyo.isListening()) {
        connection?.use(entry.name, 'inbound');
        prepared.push(entry);
        continue;
      }
      connection?.assertInbound(entry.name);
      connection?.use(entry.name);
      this._held.push(entry);
      held.set(entry.broker, [...(held.get(entry.broker) ?? []), entry.name]);
    }
    for (const [broker, names] of held) {
      log.info('listeners held back until listeners.start(...)', { broker, listeners: names });
    }
    this._prepared = prepared;
  }

  async mount(options: ListenerMountOptions = {}): Promise<void> {
    if (this._prepared === undefined) {
      this.prepare(options);
    }
    const prepared = this._prepared ?? [];
    this._prepared = undefined;
    for (const entry of prepared) {
      await this._mountOne(entry);
    }
  }

  async start(broker?: string): Promise<void> {
    for (const entry of this._held.filter((h) => broker === undefined || h.broker === broker)) {
      this._held.splice(this._held.indexOf(entry), 1);
      connections.find('broker', entry.broker)?.use(entry.name, 'inbound');
      await this._mountOne(entry);
    }
  }

  held(broker?: string): readonly string[] {
    return this._held.filter((h) => broker === undefined || h.broker === broker).map((h) => h.name);
  }

  /** Subscribes one listener, or keeps it waiting while its optional broker is down. */
  private async _mountOne(entry: WaitingListener): Promise<void> {
    const connection = connections.find('broker', entry.broker);
    if (connection !== undefined && !connection.isRequired && !connection.isUp) {
      this._waiting.push(entry);
      return;
    }
    try {
      this._subscriptions.push(await brokers.get(entry.broker).subscribe(entry.options));
    } catch (e) {
      if (!this._isDown(entry.broker, e)) {
        throw e;
      }
      this._waiting.push(entry);
    }
  }

  async mountWaiting(broker: string): Promise<void> {
    for (const entry of this._waiting.filter((w) => w.broker === broker)) {
      try {
        const subscription = await brokers.get(broker).subscribe(entry.options);
        this._waiting.splice(this._waiting.indexOf(entry), 1);
        this._subscriptions.push(subscription);
      } catch (e) {
        if (this._isDown(broker, e)) {
          // Down again: the broker is tried again in the background and comes back here.
          return;
        }
        this._waiting.splice(this._waiting.indexOf(entry), 1);
        log.error('a listener could not subscribe', e, { broker, listener: entry.name });
      }
    }
  }

  async stop(): Promise<void> {
    this._waiting.length = 0;
    this._held.length = 0;
    this._prepared = undefined;
    const running = this._subscriptions.splice(0);
    await Promise.allSettled(running.map((s) => s.stop()));
  }

  list(): Subscription[] {
    return [...this._subscriptions];
  }

  $testReset(): void {
    this._subscriptions.length = 0;
    this._waiting.length = 0;
    this._held.length = 0;
    this._prepared = undefined;
    this._lazy.clear();
    this._isPrepared = false;
  }

  /** Whether the error is of an optional broker that is down; its listeners wait for it then. */
  private _isDown(broker: string, e: unknown): boolean {
    const connection = connections.find('broker', broker);
    return (
      e instanceof BrokerUnavailableError && connection !== undefined && !connection.isRequired
    );
  }

  /** Compiles the methods of a listener class into the options of its subscription. */
  private _prepare(cls: AnyClass, compile: CompileOptions): WaitingListener {
    const options = this._classOptions(cls) ?? {};
    const { plans, targets } = this._compile(cls, compile);
    return {
      name: cls.name,
      broker: brokers.get(options.broker).name,
      options: this._subscribeOptions(
        options,
        targets,
        options.purpose ?? this._purposeOf(cls.name),
        (message) => this._handle(plans, message),
      ),
    };
  }

  /**
   * The subscription of a lazy listener from its declaration, importing nothing: its handler
   * loads the class on the first message (once; a failed load fails that message and the next one
   * loads again).
   */
  private _prepareLazy(fqn: string, declared: LazyListener): WaitingListener {
    const { options, host } = declared;
    const container = declared.compile.container;
    return {
      name: fqn,
      broker: brokers.get(options.broker).name,
      options: this._subscribeOptions(
        options,
        options.topics,
        options.purpose ?? this._purposeOf(fqn.slice(fqn.lastIndexOf('.') + 1)),
        async (message) => {
          const loaded = await host.load(container === undefined ? {} : { container });
          if (!loaded.plans.has(message.topic)) {
            // Only for a stale record: a topic it subscribed that its class no longer handles. The
            // message fails, to the dead letters, instead of being acknowledged unhandled.
            throw new DeveloperError(
              'leyyo.broker.lazy-topics-mismatch',
              `The class of the lazy listener ${fqn} handles no ${message.topic}`,
              {
                listener: fqn,
                topic: message.topic,
                hint: 'The listener subscribed at start to the topics of its record; its class, loaded since, has no @OnEvent method of this one, so leyyo gen was not run after the class changed.',
                fix: 'Run leyyo gen (npm run dev keeps it fresh) and start again; the messages in the dead letters can be replayed then.',
              },
            );
          }
          await this._handle(loaded.plans, message);
        },
      ),
    };
  }

  /**
   * The declaration of a lazy listener through `lazyHost` of `@leyyo/core`, with the broker's
   * errors.
   * @throws {DeveloperError} `leyyo.broker.invalid-listener` for a malformed FQN.
   */
  private _lazyHost(entry: LazyEntryLike): LazyHost<CompiledListener> {
    return lazyHost<CompiledListener>(entry, {
      errors: {
        invalid: (listener) =>
          new DeveloperError(
            'leyyo.broker.invalid-listener',
            `Invalid FQN of a lazy listener: ${listener}`,
            {
              listener,
              hint: 'A lazy listener is known by the FQN of its class, the entry of a unit that imports its file; the FQN is a dotted name.',
              fix: "listeners.lazy('velo.reports.ReportListener', { topics: ['orders.order-created'] }), with @Fqn('velo.reports.ReportListener') on the class.",
            },
          ),
        unlisted: (listener) =>
          setupError(
            'leyyo.broker.lazy-without-unit',
            `The lazy listener ${listener} is the entry of no unit`,
            {
              listener,
              hint: 'A lazy listener is imported through the catalog of @leyyo/core, which finds its file by the entry of a unit; no defined unit lists the FQN.',
              fix: `defineUnit('velo.reports.ReportsUnit', { entries: { '${listener}': () => import('./report.listener.ts') } });\nand check both FQNs for a typo.`,
            },
          ),
        loadFailed: (e, listener) =>
          DeveloperError.from(e, `The lazy listener ${listener} could not be loaded`, {
            $code: 'leyyo.broker.lazy-load-failed',
            listener,
            hint: 'A lazy listener is imported through the entry of its unit when its first message comes; the import failed (a missing module, an error at its top level, a dependency of the unit). The message is tried again and goes to the dead letters like any failure.',
            fix: `Check the entry of ${listener} in its unit: entries: { '${listener}': () => import('./report.listener.ts') }, and that the module loads on its own.`,
          }),
      },
      prepare: (target, listener) => this._compileLazy(target, listener),
      onLoaded: (_loaded, loadMs) => {
        log.info('lazy listener loaded', { listener: lazyFqnOf(entry), loadMs });
      },
    });
  }

  /**
   * Checks that the class the catalog gave for a lazy listener is a listener for its declared
   * topics, and compiles it.
   * @throws {DeveloperError} `leyyo.broker.lazy-not-a-listener`, `leyyo.broker.lazy-declared-twice`,
   * `leyyo.broker.lazy-topics-mismatch`, and the checks of `compileHandler`.
   */
  private _compileLazy(target: object, fqn: string): CompiledListener {
    const declared = this._lazy.get(fqn);
    const cls = target as AnyClass;
    if (typeof target !== 'function' || !registry.has(cls, listenerDef) || declared === undefined) {
      throw new DeveloperError(
        'leyyo.broker.lazy-not-a-listener',
        `The lazy listener ${fqn} is not a class of @Listener`,
        {
          listener: fqn,
          hint: 'The FQN of a lazy listener names its listener class; the catalog gave a target with that FQN which is no listener.',
          fix: `@Fqn('${fqn}')\n@Listener()\nexport class ReportListener { @OnEvent('orders.order-created') async created(data: OrderCreatedDto) { ... } }`,
        },
      );
    }
    if (declared.isRecorded) {
      // The class keeps the declaration: compared with its record, a stale one is a warning.
      lazyRecords.verify(fqn, this._recordDataOf(cls));
      return this._compile(cls, declared.compile);
    }
    this._checkLazyClass(cls, fqn);
    const compiled = this._compile(cls, declared.compile);
    const topics = declared.options.topics.map((t) => messagingPolicyTool.nameOf(t));
    const unhandled = topics.filter((t) => !compiled.plans.has(t));
    const undeclared = [...compiled.plans.keys()].filter((t) => !topics.includes(t));
    if (unhandled.length > 0 || undeclared.length > 0) {
      throw new DeveloperError(
        'leyyo.broker.lazy-topics-mismatch',
        `The topics of the lazy listener ${fqn} differ from the @OnEvent methods of its class`,
        {
          listener: fqn,
          unhandled,
          undeclared,
          hint: 'A lazy listener subscribes at start to the topics of listeners.lazy, before its class is loaded; each of them needs an @OnEvent method, and a method of another topic would never get a message.',
          fix: `Declare exactly the topics of its @OnEvent methods: listeners.lazy('${fqn}', { topics: [...] }).`,
        },
      );
    }
    return compiled;
  }

  /**
   * A lazy listener's class declares nothing on `@Listener`: the declaration is `listeners.lazy`
   * (one source).
   * @throws {DeveloperError} `leyyo.broker.lazy-declared-twice`.
   */
  private _checkLazyClass(cls: AnyClass, fqn: string): void {
    const declared = this._classOptions(cls);
    if (declared === undefined || Object.keys(declared).length === 0) {
      return;
    }
    throw new DeveloperError(
      'leyyo.broker.lazy-declared-twice',
      `The lazy listener ${fqn} declares ${Object.keys(declared).join(', ')} on its class too`,
      {
        listener: fqn,
        options: Object.keys(declared),
        hint: 'A lazy listener has one declaration, listeners.lazy(entry, options), read at start without importing the class; options on @Listener would be a second source, unknown until it is loaded.',
        fix: `Move the options into listeners.lazy('${fqn}', { ... }) and leave @Listener() on the class without them.`,
      },
    );
  }

  /**
   * A lazy listener from the record of its `@Lazy()` class: the options of its `@Listener` and the
   * topics of its `@OnEvent` methods, as `leyyo gen` read them.
   * @throws {DeveloperError} `leyyo.broker.no-topics` for a record without a topic.
   */
  private _fromRecord(record: LazyRecord): LazyListener {
    // The record holds what the decorators were given; the area knows its shape.
    const data = record.data as Partial<ListenerRecordData>;
    const topics = (data.methods ?? []).flatMap((m) => m.args);
    if (topics.length === 0) {
      throw new DeveloperError(
        'leyyo.broker.no-topics',
        `The record of the lazy listener ${record.fqn} has no topic`,
        {
          listener: record.fqn,
          file: record.file,
          hint: 'A lazy listener is subscribed at start to the topics of the @OnEvent methods its record lists, before its class is loaded; without one it would never run.',
          fix: 'Give the class an @OnEvent method and run leyyo gen; never edit src/leyyo.lazy.gen.ts by hand.',
        },
      );
    }
    return {
      options: { ...data.options, topics },
      host: this._lazyHost(record.fqn),
      isRecorded: true,
      compile: {},
    };
  }

  /**
   * The declaration of a listener class in the shape of its record (`ListenerRecordData`), so
   * `lazyRecords.verify` compares the two: the same sort as `leyyo gen`.
   */
  private _recordDataOf(cls: AnyClass): ListenerRecordData {
    const keyOf = (m: ListenerRecordData['methods'][number]): string =>
      `${m.member}\u0000${JSON.stringify(m.args)}`;
    const methods = registry
      .decoratorsOf(cls, { def: onEventDef })
      .map((e) => ({ member: e.member ?? '', args: e.options as readonly MessagingTarget[] }))
      .sort((a, b) => (keyOf(a) < keyOf(b) ? -1 : keyOf(a) > keyOf(b) ? 1 : 0));
    return { options: this._classOptions(cls) ?? {}, methods };
  }

  /** The options `@Listener` gives a class; `undefined` without any. */
  private _classOptions(cls: AnyClass): ListenerOptions | undefined {
    const [host] = registry.decoratorsOf(cls, { def: listenerDef });
    return host?.options as ListenerOptions | undefined;
  }

  /**
   * Compiles the `@OnEvent` methods of a listener class: the plan of each topic.
   * @throws {DeveloperError} `leyyo.broker.duplicate-topic`, and the checks of `compileHandler`.
   */
  private _compile(cls: AnyClass, compile: CompileOptions): CompiledListener {
    const plans = new Map<string, HandlerPlan>();
    const targets: MessagingTarget[] = [];
    for (const entry of registry.decoratorsOf(cls, { def: onEventDef })) {
      const member = entry.member ?? '';
      const plan = compileHandler(cls, member, { ...compile, joinScope: true });
      for (const target of entry.options as readonly MessagingTarget[]) {
        const topic = messagingPolicyTool.nameOf(target);
        const other = plans.get(topic);
        if (other !== undefined) {
          throw new DeveloperError(
            'leyyo.broker.duplicate-topic',
            `${topic} is handled by both ${cls.name}.${other.member} and ${cls.name}.${member}`,
            {
              topic,
              targets: [other.member, member],
              hint: 'A listener class has one consumer, so each of its topics goes to exactly one method.',
              fix: `Keep ${topic} in one @OnEvent of ${cls.name}, or move one method to another @Listener class (it gets a consumer group of its own).`,
            },
          );
        }
        plans.set(topic, plan);
        targets.push(target);
      }
    }
    return { plans, targets };
  }

  /** The options of a subscription from those of a listener. */
  private _subscribeOptions(
    options: ListenerOptions,
    topics: readonly MessagingTarget[],
    purpose: string,
    handler: (message: BrokerMessage) => Promise<void>,
  ): SubscribeOptions {
    return {
      topics,
      purpose,
      handler,
      ...(options.isBroadcast === undefined ? {} : { isBroadcast: options.isBroadcast }),
      ...(options.fromBeginning === undefined ? {} : { fromBeginning: options.fromBeginning }),
      ...(options.retries === undefined ? {} : { retries: options.retries }),
      ...(options.retryDelayMs === undefined ? {} : { retryDelayMs: options.retryDelayMs }),
      ...(options.retryMaxDelayMs === undefined
        ? {}
        : { retryMaxDelayMs: options.retryMaxDelayMs }),
      ...(options.handlerTimeoutMs === undefined
        ? {}
        : { handlerTimeoutMs: options.handlerTimeoutMs }),
      ...(options.handlerGraceMs === undefined ? {} : { handlerGraceMs: options.handlerGraceMs }),
    };
  }

  /** Runs the method of the topic; an error result is thrown, so the broker tries again. */
  private async _handle(
    plans: ReadonlyMap<string, HandlerPlan>,
    message: BrokerMessage,
  ): Promise<void> {
    const plan = plans.get(message.topic);
    if (plan === undefined) {
      return;
    }
    // The plan joins the event context the broker opened, with its correlation id and messaging
    // fields; the message itself stays in the handler context (ctx.6.2). Its headers are the
    // caller's request (`CALL_REQUEST`), so `@Authenticate` reads a token the publisher sent.
    const request = {
      headers: Object.fromEntries(
        Object.entries(message.headers).map(([name, value]) => [name.toLowerCase(), value]),
      ),
      query: {},
    };
    const result = await plan.invoke(message.data, (ctx) => {
      ctx.setLocal(EVENT_MESSAGE, message);
      ctx.setLocal(CALL_REQUEST, request);
    });
    if (!result.ok) {
      throw result.error;
    }
  }

  /** The default purpose from a class name: kebab-case without `Listener`. */
  private _purposeOf(name: string): string {
    return name
      .replace(/Listener$/, '')
      .replace(/([a-z0-9])([A-Z])/g, '$1-$2')
      .toLowerCase();
  }
}

/** The listeners of the process. */
export const listeners: ListenerPool = new ListenerPoolImpl();

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.broker.listeners', () => {
  listeners.$testReset();
});
