import {
  callSignal,
  builtin,
  CALL_REQUEST,
  compileHandler,
  connections,
  container as globalContainer,
  defineEndpoint,
  defineHost,
  DeveloperError,
  isolated,
  type IsolatedTarget,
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
  type LazyHostData,
  type LazyHost,
  type LazyRecord,
  type MessagingTarget,
  testResets,
} from '@leyyo/core';
import {
  BROKER_DEFAULT_NAME,
  type BrokerMessage,
  type DeliverOptions,
  type DeliveryOutcome,
  type SubscribeOptions,
  type Subscription,
  type WireMessage,
} from './base.ts';
import { DeliveryModeItems, type DeliveryMode } from './delivery-mode.ts';
import { BrokerUnavailableError } from './errors/broker-unavailable.error.ts';
import { brokers } from './pool.ts';
import { FQN } from './leyyo/namespace.ts';

const log = logger.named(FQN.of('ListenerPool'));

/** A listener of an optional broker that is down, subscribed once the broker is back. */
interface WaitingListener {
  /** The class name of a decorated listener, the FQN of a lazy one. */
  readonly name: string;
  readonly broker: string;
  readonly options: SubscribeOptions;
}

/** A subscription of a listener, findable by its broker and topics for `deliver`. */
interface MountedListener {
  readonly broker: string;
  readonly subscription: Subscription;
  readonly mode: DeliveryMode;
}

/** The methods of a listener class, compiled: the plan of each topic it handles. */
interface CompiledListener {
  readonly plans: ReadonlyMap<string, HandlerPlan>;
  readonly targets: readonly MessagingTarget[];
}

/**
 * A lazy listener, its class loaded on its first message: declared with `listeners.lazy`, or a
 * class of `@Lazy()` known from its record (`src/leyyo/gen/lazy.ts` of `leyyo extract`).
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
  /**
   * The class of a listener of `@Lazy() @Isolated()` (its record says `isolated`): every message
   * runs in a worker thread of its own (`isolated.run`), which loads the class; this process never
   * does.
   */
  readonly isolated?: IsolatedTarget;
}

/**
 * A message of an isolated listener as it crosses into its worker thread: the message without its
 * signal, which the worker thread takes from its call (`isolated.signal`).
 */
type IsolatedMessage = Omit<BrokerMessage, 'signal'>;

/** The name of the invoker that runs a message of an isolated listener in its worker thread. */
const EVENT_INVOKER = 'leyyo.broker.event';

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

/** The message a listener method handles: `ctx.get(EVENT_MESSAGE)` for its key and headers. */
export const EVENT_MESSAGE = token<BrokerMessage>(FQN.of('EventMessage'));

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

const listenerDef = builtin(FQN.of('Listener'), () =>
  defineHost<ListenerOptions | undefined>({
    fqn: FQN.of('Listener'),
    context: 'event',
    stereotype: 'listener',
  }),
);

const onEventDef = builtin(FQN.of('OnEvent'), () =>
  defineEndpoint<readonly MessagingTarget[]>({
    fqn: FQN.of('OnEvent'),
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
 * subscribed at start from its record (`leyyo extract`) and its file loads on its first message.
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
  /** Outcome of the serve phase for drivers that defer delivery. */
  readonly activationOutcome?: Promise<boolean>;
  /**
   * The listener classes; by default every `@Listener` class of `container` (the global one by
   * default), so an application with its own `classes` mounts only its own listeners.
   */
  readonly listeners?: readonly AnyClass[];
  /**
   * How the messages reach the listeners: `pull` subscribes a consumer of the driver per class,
   * `push` none, and the platform's messages come through `listeners.deliver(...)`. The mode of
   * `useMode` when left out (`pull` by default).
   */
  readonly mode?: DeliveryMode;
}

/** Options of `listeners.deliver`: the messages a platform pushed, and whose they are. */
export interface ListenerDeliverOptions extends DeliverOptions {
  /** The broker of the listener; `main` when left out. */
  readonly broker?: string;
  /**
   * The consumer group of the listener (`<service>.<purpose>`, `Subscription.group`); needed only
   * when several listeners read the topic.
   */
  readonly group?: string;
  /** The topic of the messages, by name or by its policy. */
  readonly topic: MessagingTarget;
  /** The messages, built by the host from the platform's (`WireMessage`). */
  readonly messages: readonly WireMessage[];
}

/** The listeners of the process: subscribed once, after the brokers are open. */
export interface ListenerPool {
  /**
   * Compiles the listener methods, before any broker opens: each class becomes an inbound user of
   * its broker (`use(cls, 'inbound')` of `@leyyo/core`), so the broker opens at start, and
   * `mount` subscribes it. The listeners of a broker whose listeners are off (`listeners: false`,
   * `BROKER_<DRIVER>_LISTENERS=off`, `BROKER_LISTENERS=off`) are held back instead, logged once at
   * `info`, until `start`. `BrokerHost` calls it at bootstrap. A listener whose broker is not
   * attached yet is compiled and kept (`unattached`) until `prepareLate` of its broker; `mount`
   * refuses the ones still left (`leyyo.broker.not-found`).
   * @throws {DeveloperError} `leyyo.broker.duplicate-topic`,
   * `leyyo.core.connections.inbound-on-outbound` for a listener of an outbound driver, and the
   * checks of `compileHandler`; for a lazy listener `leyyo.broker.lazy-without-unit` when no unit
   * lists its FQN, and `leyyo.broker.lazy-declared-twice` for its class imported before the start
   * with options on `@Listener`; `leyyo.broker.duplicate-listener` for a class of `@Lazy()` with a
   * record that `listeners.lazy` declares too, `leyyo.broker.no-topics` for a record without a
   * topic, and `leyyo.broker.request-inbound` for a pulled listener on a broker of the request
   * scope.
   *
   * A class of `@Lazy()` with a record (`lazyRecords.of('listener')`, registered by
   * `src/leyyo/gen/lazy.ts`) subscribes from the record, importing nothing, and loads on its first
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
   * record (`leyyo extract`) declares it, with the options on its class (`prepare`).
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
   * broker that is down waits for it (`mountWaiting`). `BrokerHost` calls it during serve.
   * @throws {DeveloperError} the checks of `prepare` and of `subscribe`, and
   * `leyyo.broker.not-found` for a listener whose broker is still not attached (nothing is
   * subscribed then).
   */
  mount(options?: ListenerMountOptions): Promise<void>;
  /**
   * Takes in the listeners that `prepare` kept for a broker attached after it (record-39), as
   * `prepare` does for one attached in time: each becomes an inbound user of the broker, so it
   * opens at its start, or is held back when its listeners are off. The next `mount` subscribes
   * them. `BrokerHost` calls it as the broker is attached, after it made the broker known to
   * `connections`. After `mount` there is nothing to take in: `mount` refused what was left, so a
   * broker attached while the application runs has no prepared listener.
   * @throws {DeveloperError} `leyyo.core.connections.inbound-on-outbound` and
   * `leyyo.broker.request-inbound`, as `prepare`.
   */
  prepareLate(broker: string): void;
  /** The names of the brokers that prepared listeners name and that are not attached, each once. */
  unattached(): readonly string[];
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
   * Subscribes the listeners of an optional broker that was down when they were mounted: the
   * restore of the broker's connection (`ConnectionSpec.restore` of `@leyyo/core`), run by the core
   * each time it is back. A listener that cannot subscribe keeps waiting; the first error comes
   * out, so the core runs it again with backoff (an unavailable error marks the broker down, and
   * its return runs it again). A developer error (a mistake of the setup) never heals: that
   * listener is dropped and logged as `error`.
   * @throws {Error} the first error of a listener that could not subscribe.
   */
  mountWaiting(broker: string): Promise<void>;
  /** The listener classes waiting for their broker to take them, of one broker or of all. */
  waiting(broker?: string): readonly string[];
  /**
   * Sets how the next `mount` subscribes the listeners when its options say nothing: `push` where
   * a platform hands the messages over (an edge queue consumer, a function triggered by a topic, a
   * push subscription), so `BrokerHost` mounts them that way at bootstrap. A pushed listener
   * takes nothing from its broker: it opens nothing at start (the broker opens on its first
   * publish or dead letter) and is never held back. Call it before the start; listeners mounted
   * already keep their mode.
   * @throws {DeveloperError} `leyyo.broker.invalid-options` for another mode.
   */
  useMode(mode: DeliveryMode): void;
  /** The mode `mount` uses when its options say nothing; `pull` by default. */
  readonly mode: DeliveryMode;
  /**
   * Handles messages a platform pushed in the `@OnEvent` method of their topic, of the listener
   * mounted with `mode: 'push'` that reads it (lazy ones load on their first message), and answers
   * the outcome of each in their order (`Subscription.deliver`): the host of the platform
   * acknowledges a message that `isAcked` and gives back the others, with `retryDelayMs` when
   * given. After `stop` (a shutdown) every message is given back, so the platform delivers it
   * again.
   * ```ts
   * export default {
   *   async queue(batch) {
   *     const outcomes = await listeners.deliver({
   *       topic: 'orders.order-created',
   *       messages: batch.messages.map((m) => ({ value: JSON.stringify(m.body), headers: {}, messageId: m.id, deliveryCount: m.attempts })),
   *     });
   *     batch.messages.forEach((m, i) => {
   *       const outcome = outcomes[i];
   *       if (outcome?.isAcked) m.ack();
   *       else m.retry({ delaySeconds: Math.ceil((outcome?.retryDelayMs ?? 0) / 1000) });
   *     });
   *   },
   * };
   * ```
   * @throws {DeveloperError} `leyyo.broker.not-found` for an unknown broker,
   * `leyyo.broker.no-push-listener` when no listener of the topic is mounted,
   * `leyyo.broker.ambiguous-listener` when several read it and no `group` says which,
   * `leyyo.broker.not-push` when it is mounted with `mode: 'pull'`, and the checks of
   * `Subscription.deliver`.
   */
  deliver(options: ListenerDeliverOptions): Promise<DeliveryOutcome[]>;
  /** Stops every subscription; `BrokerHost` calls it at shutdown, before the brokers close. */
  stop(): Promise<void>;
  /** The running subscriptions, one per listener class. */
  list(): Subscription[];
  /**
   * Only for tests: forgets the subscriptions, the prepared, held and waiting listeners without
   * stopping them, and the mode.
   */
  $testReset(): void;
}

class ListenerPoolImpl implements ListenerPool {
  private readonly _subscriptions: MountedListener[] = [];
  private _mode: DeliveryMode = 'pull';
  /** Set by `stop` (a shutdown), cleared by the next `mount`. */
  private _isStopped = false;
  private readonly _waiting: WaitingListener[] = [];
  /** The listeners `prepare` compiled for `mount`. */
  private _prepared: WaitingListener[] | undefined;
  /** The listeners held back at start, until `start`. */
  private readonly _held: WaitingListener[] = [];
  /** The lazy listeners declared (`lazy`), by FQN; prepared with the others. */
  private readonly _lazy = new Map<string, LazyListener>();
  /** Whether `prepare` ran; a lazy listener declared later would never subscribe. */
  private _isPrepared = false;
  /** The listeners compiled by `prepare` whose broker was not attached, until `prepareLate`. */
  private readonly _unattached: WaitingListener[] = [];

  get mode(): DeliveryMode {
    return this._mode;
  }

  useMode(mode: DeliveryMode): void {
    this._mode = this._checkMode(mode);
  }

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
      mode = this._mode,
      ...compile
    } = options;
    this._checkMode(mode);
    this._isPrepared = true;
    this._unattached.length = 0;
    const records = new Map<string, LazyRecord>();
    for (const record of lazyRecords.of('listener')) {
      if (this._lazy.get(record.fqn)?.isRecorded === false) {
        throw setupError(
          'leyyo.broker.duplicate-listener',
          `The listener ${record.fqn} is marked @Lazy() and declared with listeners.lazy as well`,
          {
            listener: record.fqn,
            file: record.file,
            hint: 'A listener is known by its FQN and has one consumer, so it has one declaration: the record leyyo extract wrote of its @Lazy() class, or listeners.lazy.',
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
      entries.push(this._prepare(cls, { ...compile, container }, mode));
    }
    // The classes of `@Lazy()` not loaded: subscribed from their records, importing nothing.
    for (const record of records.values()) {
      this._lazy.set(record.fqn, this._fromRecord(record));
    }
    for (const [fqn, declared] of this._lazy) {
      declared.host.check();
      declared.compile = { ...compile, container };
      entries.push(this._prepareLazy(fqn, declared, mode));
    }
    // One whose broker is not attached yet waits for it (`prepareLate`, record-39).
    const attached = entries.filter((e) => brokers.find(e.broker) !== undefined);
    this._unattached.push(...entries.filter((e) => !attached.includes(e)));
    this._prepared = this._assign(attached);
  }

  prepareLate(broker: string): void {
    const late = this._unattached.filter((u) => u.broker === broker);
    for (const entry of late) {
      this._unattached.splice(this._unattached.indexOf(entry), 1);
    }
    // `_prepared` is there while one is unattached: `mount` refuses to run with any left.
    this._prepared?.push(...this._assign(late));
  }

  unattached(): readonly string[] {
    return [...new Set(this._unattached.map((u) => u.broker))];
  }

  /**
   * Makes each compiled listener a user of its attached broker and gives back the ones to
   * subscribe; those of a broker whose listeners are off are held back, logged once per broker.
   */
  private _assign(entries: readonly WaitingListener[]): WaitingListener[] {
    const prepared: WaitingListener[] = [];
    const held = new Map<string, string[]>();
    for (const entry of entries) {
      // The class listens on the broker (`usedBy` of /infra/ready); an inbound user opens it at
      // start.
      const connection = connections.find('broker', entry.broker);
      if (entry.options.mode === 'push') {
        // A pushed listener takes nothing from its broker: it opens nothing at start and is never
        // held back.
        connection?.use(entry.name);
        prepared.push(entry);
        continue;
      }
      this._checkScope(entry);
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
    return prepared;
  }

  async mount(options: ListenerMountOptions = {}): Promise<void> {
    if (this._prepared === undefined) {
      this.prepare(options);
    }
    const [missing] = this._unattached;
    if (missing !== undefined) {
      // As before record-39: a listener whose broker is never attached stops the start.
      brokers.get(missing.broker);
    }
    const prepared = this._prepared ?? [];
    this._prepared = undefined;
    this._isStopped = false;
    for (const entry of prepared) {
      await this._mountOne(
        options.activationOutcome === undefined
          ? entry
          : {
              ...entry,
              options: { ...entry.options, activationOutcome: options.activationOutcome },
            },
      );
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
    // A pushed listener calls nothing of its broker to subscribe: it never waits for it.
    const isPushed = entry.options.mode === 'push';
    if (!isPushed && connection !== undefined && !connection.isRequired && !connection.isUp) {
      this._waiting.push(entry);
      return;
    }
    try {
      this._add(entry, await brokers.get(entry.broker).subscribe(entry.options));
    } catch (e) {
      if (!this._isDown(entry.broker, e)) {
        throw e;
      }
      this._waiting.push(entry);
    }
  }

  async mountWaiting(broker: string): Promise<void> {
    let failure: { readonly error: unknown } | undefined;
    for (const entry of this._waiting.filter((w) => w.broker === broker)) {
      try {
        const subscription = await brokers.get(broker).subscribe(entry.options);
        this._waiting.splice(this._waiting.indexOf(entry), 1);
        this._add(entry, subscription);
      } catch (e) {
        if (this._isDown(broker, e)) {
          // Down again: the core marks it down and runs this again once it is back.
          throw e;
        }
        if (e instanceof DeveloperError) {
          // A mistake of the setup never heals by trying again: dropped, loudly.
          this._waiting.splice(this._waiting.indexOf(entry), 1);
          log.error('a listener could not subscribe', e, { broker, listener: entry.name });
          continue;
        }
        // Kept waiting, never dropped: the core runs this again with backoff.
        log.debug('a listener could not subscribe', e, { broker, listener: entry.name });
        failure ??= { error: e };
      }
    }
    if (failure !== undefined) {
      throw failure.error;
    }
  }

  waiting(broker?: string): readonly string[] {
    return this._waiting
      .filter((w) => broker === undefined || w.broker === broker)
      .map((w) => w.name);
  }

  async deliver(options: ListenerDeliverOptions): Promise<DeliveryOutcome[]> {
    const { broker: given, group, topic: target, messages, ...deliver } = options;
    const found = brokers.get(given);
    const broker = found.name;
    const topic = messagingPolicyTool.nameOf(target);
    const reading = this._subscriptions.filter(
      (m) =>
        m.broker === broker &&
        m.subscription.topics.includes(topic) &&
        (group === undefined || m.subscription.group === group),
    );
    const pushed = reading.filter((m) => m.mode === 'push');
    const [first, ...others] = pushed;
    if (first !== undefined && others.length === 0) {
      return first.subscription.deliver(topic, messages, deliver);
    }
    if (pushed.length > 1) {
      const groups = pushed.map((m) => m.subscription.group);
      throw new DeveloperError(
        'leyyo.broker.ambiguous-listener',
        `${String(groups.length)} listeners read ${topic}`,
        {
          connection: broker,
          driver: found.tech,
          topic,
          groups,
          hint: 'Each listener of a topic has a consumer group of its own and gets every message; the platform pushes the messages of one group, which the delivery has to name.',
          fix: `listeners.deliver({ topic: '${topic}', group: '${groups[0] ?? ''}', messages }).`,
        },
      );
    }
    const [pulled] = reading;
    if (pulled !== undefined) {
      return pulled.subscription.deliver(topic, messages, deliver);
    }
    if (this._isStopped) {
      // A shutdown: the platform delivers the messages again, to this pod's successor.
      return messages.map(() => ({
        isAcked: false,
        error: new BrokerUnavailableError({ connection: broker, driver: found.tech, op: 'stop' }),
      }));
    }
    throw new DeveloperError(
      'leyyo.broker.no-push-listener',
      `No listener handles the messages of ${topic}`,
      {
        connection: broker,
        driver: found.tech,
        topic,
        ...(group === undefined ? {} : { group }),
        hint: 'listeners.deliver(...) hands a message to the @OnEvent method of its topic on its broker, mounted at the start; none is mounted for this topic (and group) here.',
        fix: `Add an @OnEvent('${topic}') method to a @Listener class of the application (on broker ${broker}), and mount the listeners with mode push: listeners.useMode('push') before the start.`,
      },
    );
  }

  async stop(): Promise<void> {
    this._isStopped = true;
    this._waiting.length = 0;
    this._held.length = 0;
    this._unattached.length = 0;
    this._prepared = undefined;
    const running = this._subscriptions.splice(0);
    await Promise.allSettled(running.map((m) => m.subscription.stop()));
  }

  list(): Subscription[] {
    return this._subscriptions.map((m) => m.subscription);
  }

  $testReset(): void {
    this._subscriptions.length = 0;
    this._mode = 'pull';
    this._isStopped = false;
    this._waiting.length = 0;
    this._held.length = 0;
    this._prepared = undefined;
    this._lazy.clear();
    this._isPrepared = false;
    this._unattached.length = 0;
  }

  /** Keeps a subscription, findable by its broker and topics for `deliver`. */
  private _add(entry: WaitingListener, subscription: Subscription): void {
    this._subscriptions.push({
      broker: entry.broker,
      subscription,
      mode: entry.options.mode ?? 'pull',
    });
  }

  /**
   * Refuses a listener that takes its messages on a broker of the request scope: a consumer lives
   * as long as the process, a client of that scope only as long as one request.
   * @throws {DeveloperError} `leyyo.broker.request-inbound`.
   */
  private _checkScope(entry: WaitingListener): void {
    const found = brokers.get(entry.broker);
    if (found.connectionScope !== 'request') {
      return;
    }
    throw new DeveloperError(
      'leyyo.broker.request-inbound',
      `The listener ${entry.name} consumes on ${entry.broker}, which opens a client per request`,
      {
        connection: entry.broker,
        driver: found.tech,
        listener: entry.name,
        hint: 'A listener holds its consumer open for the life of the process; a connection of the request scope closes its client with each request, so the consumer would die with it.',
        fix: `Mount the listener on a broker of the process scope (leave connectionScope out of ${entry.broker}), or deliver its messages with mode: 'push'.`,
      },
    );
  }

  /** @throws {DeveloperError} `leyyo.broker.invalid-options` for a mode that is not pull or push. */
  private _checkMode(mode: DeliveryMode): DeliveryMode {
    if (!(DeliveryModeItems as readonly string[]).includes(mode)) {
      throw new DeveloperError('leyyo.broker.invalid-options', "A mode is 'pull' or 'push'", {
        option: 'mode',
        value: mode,
        hint: 'pull subscribes a consumer of the driver per listener class; push subscribes none and takes the messages a platform hands over through listeners.deliver(...).',
        fix: "Give 'pull' (the default) or 'push': listeners.useMode('push').",
      });
    }
    return mode;
  }

  /** Whether the error is of an optional broker that is down; its listeners wait for it then. */
  private _isDown(broker: string, e: unknown): boolean {
    const connection = connections.find('broker', broker);
    return (
      e instanceof BrokerUnavailableError && connection !== undefined && !connection.isRequired
    );
  }

  /** Compiles the methods of a listener class into the options of its subscription. */
  private _prepare(cls: AnyClass, compile: CompileOptions, mode: DeliveryMode): WaitingListener {
    const options = this._classOptions(cls) ?? {};
    const { plans, targets } = this._compile(cls, compile);
    return {
      name: cls.name,
      broker: options.broker ?? BROKER_DEFAULT_NAME,
      options: this._subscribeOptions(
        options,
        targets,
        options.purpose ?? this._purposeOf(cls.name),
        (message) => this._handle(plans, message),
        mode,
      ),
    };
  }

  /**
   * The subscription of a lazy listener from its declaration, importing nothing: its handler
   * loads the class on the first message (once; a failed load fails that message and the next one
   * loads again).
   */
  private _prepareLazy(fqn: string, declared: LazyListener, mode: DeliveryMode): WaitingListener {
    const { options, host } = declared;
    const container = declared.compile.container;
    return {
      name: fqn,
      broker: options.broker ?? BROKER_DEFAULT_NAME,
      options: this._subscribeOptions(
        options,
        options.topics,
        options.purpose ?? this._purposeOf(fqn.slice(fqn.lastIndexOf('.') + 1)),
        async (message) => {
          if (declared.isolated !== undefined) {
            await this._runIsolated(declared.isolated, message);
            return;
          }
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
                hint: 'The listener subscribed at start to the topics of its record; its class, loaded since, has no @OnEvent method of this one, so leyyo extract was not run after the class changed.',
                fix: 'Run leyyo extract (npm run dev keeps it fresh) and start again; the messages in the dead letters can be replayed then.',
              },
            );
          }
          await this._handle(loaded.plans, message);
        },
        mode,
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
   * topics of its `@OnEvent` methods, as `leyyo extract` read them.
   * @throws {DeveloperError} `leyyo.broker.no-topics` for a record without a topic.
   */
  private _fromRecord(record: LazyRecord): LazyListener {
    // The record holds what the decorators were given; the area knows its shape.
    const data = record.data as Partial<LazyHostData>;
    const topics = (data.methods ?? []).flatMap((m) => m.args as readonly MessagingTarget[]);
    if (topics.length === 0) {
      throw new DeveloperError(
        'leyyo.broker.no-topics',
        `The record of the lazy listener ${record.fqn} has no topic`,
        {
          listener: record.fqn,
          file: record.file,
          hint: 'A lazy listener is subscribed at start to the topics of the @OnEvent methods its record lists, before its class is loaded; without one it would never run.',
          fix: 'Give the class an @OnEvent method and run leyyo extract; never edit src/leyyo/gen/lazy.ts by hand.',
        },
      );
    }
    return {
      options: { ...(data.options as ListenerOptions | undefined), topics },
      host: this._lazyHost(record.fqn),
      isRecorded: true,
      compile: {},
      // The core registers an isolated record only with its URL.
      ...(record.isolated === true && record.url !== undefined
        ? { isolated: { fqn: record.fqn, url: record.url } }
        : {}),
    };
  }

  /**
   * Runs a message of an isolated listener in a worker thread of its own (`isolated.run` through
   * the invoker `leyyo.broker.event`), in the event context the broker opened, which the worker
   * thread takes over: the message's signal (its timeout, the stop of its consumer) aborts it. Its
   * error is revived as its class and thrown, so the broker tries the message again or moves it to
   * the dead letters, as for a listener loaded here.
   */
  private async _runIsolated(target: IsolatedTarget, message: BrokerMessage): Promise<void> {
    const carried: IsolatedMessage = {
      topic: message.topic,
      key: message.key,
      data: message.data,
      dataVersion: message.dataVersion,
      headers: message.headers,
    };
    // Only the timeout and a lost claim end the call; a stop is told to the worker thread, whose
    // method may finish early, as one that is loaded here (common-t2228).
    const cut = callSignal.signal;
    await isolated.run(target, message.topic, [carried], {
      invoker: EVENT_INVOKER,
      ...(cut === undefined
        ? { signal: message.signal }
        : { signal: cut, stopSignal: message.signal }),
    });
  }

  /**
   * In the worker thread of an isolated listener: compiles the `@OnEvent` method of `topic` of the
   * class and handles the message, as the main thread handles a message of a listener it loaded.
   * @throws {DeveloperError} `leyyo.broker.lazy-not-a-listener`, `leyyo.broker.lazy-topics-mismatch`;
   * the error of the method.
   */
  async runIsolated(cls: AnyClass, topic: string, carried: IsolatedMessage): Promise<void> {
    const fqn = nameOf(cls);
    if (!registry.has(cls, listenerDef)) {
      throw new DeveloperError(
        'leyyo.broker.lazy-not-a-listener',
        `The isolated listener ${fqn} is not a class of @Listener`,
        {
          listener: fqn,
          hint: 'The record of an isolated listener names its class by FQN; the worker thread loaded a class with that FQN which is no listener.',
          fix: `@Fqn('${fqn}')\n@Lazy()\n@Isolated()\n@Listener()\nexport class ReportListener { @OnEvent('orders.order-created') async created(data: OrderCreatedDto) { ... } }`,
        },
      );
    }
    const entry = registry
      .decoratorsOf(cls, { def: onEventDef })
      .find((e) =>
        (e.options as readonly MessagingTarget[]).some(
          (t) => messagingPolicyTool.nameOf(t) === topic,
        ),
      );
    if (entry === undefined) {
      throw new DeveloperError(
        'leyyo.broker.lazy-topics-mismatch',
        `The class of the isolated listener ${fqn} handles no ${topic}`,
        {
          listener: fqn,
          topic,
          hint: 'The listener subscribed at start to the topics of its record; its class has no @OnEvent method of this one, so leyyo extract was not run after the class changed.',
          fix: 'Run leyyo extract (npm run dev keeps it fresh) and start again; the messages in the dead letters can be replayed then.',
        },
      );
    }
    const plan = compileHandler(cls, entry.member ?? '', { joinScope: true });
    const message: BrokerMessage = {
      ...carried,
      signal: isolated.signal ?? new AbortController().signal,
    };
    await this._handle(new Map([[topic, plan]]), message);
  }

  /**
   * The declaration of a listener class in the shape of its record, so `lazyRecords.verify`
   * compares the two: built by `lazyRecords.hostDataOf`, in the order of `leyyo extract`.
   */
  private _recordDataOf(cls: AnyClass): LazyHostData {
    return lazyRecords.hostDataOf(cls, { host: listenerDef, method: onEventDef });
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
    mode: DeliveryMode,
  ): SubscribeOptions {
    return {
      topics,
      purpose,
      handler,
      ...(mode === 'pull' ? {} : { mode }),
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
    // Read before the plan makes its own context the source: the time and the lease of the try.
    const cut = callSignal.signal;
    const result = await plan.invoke(message.data, (ctx) => {
      if (cut !== undefined) {
        ctx.$leyyo.follow(cut);
      }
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

const listenersImpl = new ListenerPoolImpl();
/** The listeners of the process. */
export const listeners: ListenerPool = listenersImpl;

// The worker thread of an isolated listener imports this package with the class (its `@Listener`),
// so the invoker that handles its messages is there.
isolated.$leyyo.defineInvoker(EVENT_INVOKER, (cls, topic, args) =>
  listenersImpl.runIsolated(cls, topic, args[0] as IsolatedMessage),
);

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.broker.listeners', () => {
  listeners.$testReset();
});
