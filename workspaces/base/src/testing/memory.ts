import { config, deployment, DeveloperError, developerWarnings } from '@leyyo/core';
import {
  BrokerBase,
  BrokerMemoryConfig,
  BrokerSetup,
  type BrokerOptions,
  type BrokerSettings,
  type WireDeadLetters,
  type WireConsumer,
  type WireConsumerOptions,
  type WireMessage,
} from '@leyyo/broker';

interface Group {
  isActive: boolean;
  readonly options: WireConsumerOptions;
  offset: Map<string, number>;
  chain: Promise<void>;
  isStopped: boolean;
  /** Set by `$testEnd`: the consumer ended by itself. */
  hasEnded?: boolean;
  /** The deliveries of the message each topic is at, while it is not handled. */
  readonly deliveries: Map<string, number>;
}

/** What `BrokerMemory` keeps: the messages of each topic. */
export type MemoryTopics = Map<string, WireMessage[]>;

/** The options of a memory broker: how consumers retry, and why it may run outside tests. */
export interface BrokerMemoryOptions extends BrokerOptions {
  /**
   * Why memory is fine outside `development` and `test` (one process, a demo);
   * `BROKER_MEMORY_REASON` does the same without code.
   */
  readonly memory?: { readonly reason?: string };
}

/**
 * A broker in the process's memory, for tests of code that publishes or consumes and for an
 * application of one process that may lose its messages:
 * `BrokerMemory.create().configure({}).attach()`. Outside `development` and `test` it opens only
 * with a stated reason (`memory: { reason }` or `BROKER_MEMORY_REASON`). Each group gets every message once, in order; a
 * message whose handling fails comes again to the same group, its `deliveryCount` one higher. It has no config:
 * `.configure(...)` takes only options.
 */
export class BrokerMemory extends BrokerBase<
  MemoryTopics,
  BrokerMemoryOptions,
  BrokerMemoryOptions
> {
  /** Opens at start unless `eager: false` (or the area's `_EAGER` key) says otherwise. */
  static override defaultEager = true;

  private readonly _topics: MemoryTopics = new Map();
  private readonly _groups = new Map<string, Group>();
  /** Where the readers of kept dead letters (`isKept`) are, by topic: what they took is gone. */
  private readonly _kept = new Map<string, Map<string, number>>();
  private _isConnected = false;

  /** The setup of a memory broker. */
  static create(name?: string): BrokerSetup<BrokerMemory, BrokerMemoryOptions> {
    return new BrokerSetup<BrokerMemory, BrokerMemoryOptions>(
      name,
      (settings, n) => new BrokerMemory(n, settings),
      undefined,
    );
  }

  protected constructor(
    name: string,
    settings: BrokerSettings<BrokerMemoryOptions, BrokerMemoryOptions>,
  ) {
    super('memory', name, settings);
  }

  /**
   * The messages of each topic.
   * @throws {DeveloperError} `leyyo.broker.not-open` before the broker is open.
   */
  get native(): MemoryTopics {
    return this.requireOpen(this._isConnected ? this._topics : undefined, 'memory topics');
  }

  /** Whether the broker is open. */
  get isConnected(): boolean {
    return this._isConnected;
  }

  /**
   * Opens the broker.
   * @throws {DeveloperError} `leyyo.broker.memory.refused` outside `development` and `test`
   * without a reason.
   */
  protected open(): Promise<void> {
    // A refusal thrown here rejects the `connect()` that opens the broker.
    this._checkReason();
    this._isConnected = true;
    return Promise.resolve();
  }

  /** Nothing in `test`, a warning in `development`, a reason everywhere else. */
  private _checkReason(): void {
    const environment = deployment.environment;
    if (environment === 'test') {
      return;
    }
    if (environment === 'development') {
      developerWarnings.warn(
        'leyyo.broker.memory',
        `The broker ${this.name} keeps its messages in memory`,
        {
          connection: this.name,
          hint: 'Its messages reach only the listeners of this process and are lost when it stops; outside development and test it needs a reason.',
          fix: `Attach the driver of your server, as it will run in production: BrokerKafka.create('${this.name}').configure(BrokerKafkaConfig).attach() of @leyyo/broker-kafka.`,
        },
      );
      return;
    }
    // Without a loaded config (a script) the section is read from its sources as they are. The
    // option first, the variable second; an empty text of one never hides the other.
    const reason = [
      this.resolved().memory?.reason,
      config.isLoaded
        ? config.get(BrokerMemoryConfig).reason
        : config.$leyyo.peek(BrokerMemoryConfig)?.reason,
    ].find((i) => typeof i === 'string' && i.trim() !== '');
    if (reason === undefined) {
      throw new DeveloperError(
        'leyyo.broker.memory.refused',
        `The broker ${this.name} would keep its messages in memory in ${environment}`,
        {
          connection: this.name,
          environment,
          hint: 'Its messages reach only the listeners of the same process and are lost when it stops, so it runs outside development and test only with a stated reason (one process, a demo).',
          fix: `For an application of one process that may lose its messages, state why memory is fine; one line is enough:\nBROKER_MEMORY_REASON='one process'\n(or BrokerMemory.create('${this.name}').configure({ memory: { reason: 'one process' } }).attach()). Else attach the driver of a server: BrokerKafka.create('${this.name}').configure(BrokerKafkaConfig).attach() of @leyyo/broker-kafka.`,
        },
      );
    }
    developerWarnings.warn(
      'leyyo.broker.memory.exception',
      `The broker ${this.name} keeps its messages in memory in ${environment}`,
      {
        connection: this.name,
        environment,
        reason,
        hint: 'The reason is taken as given and cannot be checked. Another pod never gets these messages, and a restart loses them.',
      },
    );
  }

  /**
   * Only for tests: ends the consumer of a group as if its loop failed, so it takes no more
   * messages and tells it is no longer running (`WireConsumer.isRunning`).
   */
  $testEnd(group: string): void {
    const found = this._groups.get(group);
    if (found !== undefined) {
      found.isStopped = true;
      found.hasEnded = true;
    }
  }

  /** Waits until every group handled what was published so far. */
  async drain(): Promise<void> {
    await Promise.all([...this._groups.values()].map((g) => g.chain));
  }

  protected disconnect(): Promise<void> {
    this._isConnected = false;
    return Promise.resolve();
  }

  /** The memory keeps a message as it is: a value in a binary format goes as it is (broker-11). */
  override readonly canCarryBytes: boolean = true;

  /** Every letter is there to look at, and one taken out leaves the others in their order. */
  protected override readonly deadLetters: WireDeadLetters = {
    read: (topic, _group, cursor, limit) => {
      const list = this._topics.get(topic) ?? [];
      // What a replay took is gone, as from a queue.
      const from = Number(cursor ?? this._kept.get(topic)?.get(topic) ?? 0);
      const letters = list
        .slice(from, from + limit)
        .map((message, at) => ({ position: String(from + at), message }));
      const next = from + letters.length;
      return Promise.resolve({ letters, ...(next < list.length ? { next: String(next) } : {}) });
    },
    remove: (topic, position) => {
      const at = Number(position);
      const removed = this._topics.get(topic)?.splice(at, 1) ?? [];
      const offsets = [...this._groups.values()].map((g) => g.offset);
      for (const offset of [...offsets, ...[...this._kept.values()]]) {
        const next = offset.get(topic);
        if (removed.length > 0 && next !== undefined && next > at) {
          offset.set(topic, next - 1);
        }
      }
      return Promise.resolve(removed.length > 0);
    },
  };

  protected send(topic: string, messages: readonly WireMessage[]): Promise<void> {
    const list = this._topics.get(topic);
    if (list === undefined) {
      return Promise.reject(
        new DeveloperError('leyyo.broker.memory.unknown-topic', 'The topic was never created', {
          connection: this.name,
          driver: this.tech,
          topic,
          hint: 'The base creates a topic before its first publish; a driver that sends to a topic it never created skipped createTopics.',
          fix: 'Publish through BrokerBase.publish, or call ensureTopics([topic]) before a send of your own.',
        }),
      );
    }
    list.push(...messages);
    for (const group of this._groups.values()) {
      if (group.options.topics.includes(topic)) {
        this._deliver(group);
      }
    }
    return Promise.resolve();
  }

  protected createTopics(topics: readonly string[]): Promise<void> {
    for (const topic of topics) {
      if (!this._topics.has(topic)) {
        this._topics.set(topic, []);
      }
    }
    return Promise.resolve();
  }

  protected consume(options: WireConsumerOptions): Promise<WireConsumer> {
    const existing = this._groups.get(options.group);
    const keptKey = options.isKept === true ? options.topics.join(',') : undefined;
    const offset =
      existing?.offset ??
      (keptKey === undefined ? undefined : this._kept.get(keptKey)) ??
      new Map(
        options.topics.map((t) => [
          t,
          options.fromBeginning ? 0 : (this._topics.get(t)?.length ?? 0),
        ]),
      );
    const outcome = options.activationOutcome;
    const stopping = new AbortController();
    const group: Group = {
      isActive: outcome === undefined,
      options,
      offset,
      chain: Promise.resolve(),
      isStopped: false,
      deliveries: new Map(),
    };
    this._groups.set(options.group, group);
    if (outcome === undefined) {
      this._deliver(group);
    } else {
      void this.whenActivated(outcome, stopping.signal).then((active) => {
        if (active && !group.isStopped && this._groups.get(options.group) === group) {
          group.isActive = true;
          this._deliver(group);
        }
      });
    }
    return Promise.resolve({
      isRunning: () => group.hasEnded !== true,
      // The messages after the group's offset on each topic; nothing to ask in memory.
      lag: () =>
        Promise.resolve(
          options.topics.reduce(
            (sum, t) =>
              sum + Math.max(0, (this._topics.get(t)?.length ?? 0) - (group.offset.get(t) ?? 0)),
            0,
          ),
        ),
      stop: async () => {
        stopping.abort();
        group.isStopped = true;
        if (this._groups.get(options.group) === group) {
          this._groups.delete(options.group);
        }
        await group.chain;
        if (keptKey !== undefined) {
          // Like a queue: the dead letters a replay took do not come to the next one.
          this._kept.set(keptKey, group.offset);
        }
      },
    });
  }

  private _deliver(group: Group): void {
    if (!group.isActive) {
      return;
    }
    group.chain = group.chain.then(async () => {
      for (const topic of group.options.topics) {
        const list = this._topics.get(topic) ?? [];
        while (!group.isStopped) {
          // Read again each time: a dead letter taken out moves the ones behind it up.
          const next = group.offset.get(topic) ?? 0;
          const message = list[next];
          if (message === undefined) {
            break;
          }
          // Counted like a server does: a message given back comes again with one delivery more.
          const deliveryCount = (group.deliveries.get(topic) ?? 0) + 1;
          group.deliveries.set(topic, deliveryCount);
          try {
            await group.options.onMessage(topic, {
              ...message,
              messageId: `${topic}:${String(next)}`,
              deliveryCount,
            });
            const at = group.offset.get(topic) ?? 0;
            if (list[at] === message) {
              group.offset.set(topic, at + 1);
            }
            group.deliveries.delete(topic);
          } catch {
            // Not handled: it comes again with the next delivery.
            return;
          }
        }
      }
    });
  }
}
