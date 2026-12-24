import { DeveloperError } from '@leyyo/core';
import {
  BrokerBase,
  BrokerSetup,
  type BrokerOptions,
  type BrokerSettings,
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

/** The options of a memory broker: only how consumers retry. */
export type BrokerMemoryOptions = BrokerOptions;

/**
 * A broker in the process's memory, for tests of code that publishes or consumes:
 * `BrokerMemory.create().configure({}).attach()`. Each group gets every message once, in order; a
 * message whose handling fails comes again to the same group, its `deliveryCount` one higher. It has no config:
 * `.configure(...)` takes only options.
 */
export class BrokerMemory extends BrokerBase<MemoryTopics> {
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

  /** Opens the broker. */
  protected open(): Promise<void> {
    this._isConnected = true;
    return Promise.resolve();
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
        let next = group.offset.get(topic) ?? 0;
        while (!group.isStopped && next < list.length) {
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
            next++;
            group.offset.set(topic, next);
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
