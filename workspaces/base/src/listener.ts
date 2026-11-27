import {
  builtin,
  CALL_REQUEST,
  compileHandler,
  connections,
  container as globalContainer,
  defineEndpoint,
  defineHost,
  DeveloperError,
  logger,
  messagingPolicyTool,
  registry,
  stereotypes,
  token,
  type AnyClass,
  type CompileOptions,
  type HandlerPlan,
  type MessagingTarget,
  testResets,
} from '@leyyo/core';
import type { BrokerMessage, SubscribeOptions, Subscription } from './base.ts';
import { BrokerUnavailableError } from './errors/broker-unavailable.error.ts';
import { brokers } from './pool.ts';

const log = logger.named('leyyo.broker.ListenerPool');

/** A listener of an optional broker that is down, subscribed once the broker is back. */
interface WaitingListener {
  readonly cls: AnyClass;
  readonly broker: string;
  readonly options: SubscribeOptions;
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
 * Its methods share one consumer group; listeners are injectable.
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
   * checks of `compileHandler`.
   */
  prepare(options?: ListenerMountOptions): void;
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

  prepare(options: ListenerMountOptions = {}): void {
    const {
      container = globalContainer,
      listeners = container.classesBy(listenerDef),
      ...compile
    } = options;
    const prepared: WaitingListener[] = [];
    const held = new Map<string, string[]>();
    for (const cls of listeners) {
      const entry = this._prepare(cls, { ...compile, container });
      // The class listens on the broker (`usedBy` of /infra/ready); an inbound user opens it at
      // start.
      const connection = connections.find('broker', entry.broker);
      if (brokers.get(entry.broker).$leyyo.isListening()) {
        connection?.use(cls.name, 'inbound');
        prepared.push(entry);
        continue;
      }
      connection?.assertInbound(cls.name);
      connection?.use(cls.name);
      this._held.push(entry);
      held.set(entry.broker, [...(held.get(entry.broker) ?? []), cls.name]);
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
      connections.find('broker', entry.broker)?.use(entry.cls.name, 'inbound');
      await this._mountOne(entry);
    }
  }

  held(broker?: string): readonly string[] {
    return this._held
      .filter((h) => broker === undefined || h.broker === broker)
      .map((h) => h.cls.name);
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
        log.error('a listener could not subscribe', e, { broker, listener: entry.cls.name });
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
    const [host] = registry.decoratorsOf(cls, { def: listenerDef });
    const options = (host?.options as ListenerOptions | undefined) ?? {};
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
    return {
      cls,
      broker: brokers.get(options.broker).name,
      options: {
        topics: targets,
        purpose: options.purpose ?? this._purposeOf(cls),
        handler: (message) => this._handle(plans, message),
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
      },
    };
  }

  /** Runs the method of the topic; an error result is thrown, so the broker tries again. */
  private async _handle(plans: Map<string, HandlerPlan>, message: BrokerMessage): Promise<void> {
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

  private _purposeOf(cls: AnyClass): string {
    return cls.name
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
