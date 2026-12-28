import { isolated, type MessagingTarget } from '@leyyo/core';
import type { BrokerBase, PublishInput, ReplayOptions, ReplayResult } from './base.ts';
import type {
  DeadLetter,
  DeadLetterListOptions,
  DeadLetterPage,
  DeadLetterSelection,
} from './dead-letters.ts';

/** The relay of a publish (`isolated.relay` of `@leyyo/core`). */
const PUBLISH = 'leyyo.broker.publish';
/** The relay of `ensureTopics`. */
const ENSURE_TOPICS = 'leyyo.broker.ensure-topics';
/** The relay of `replay`. */
const REPLAY = 'leyyo.broker.replay';
/** The relays of `listDeadLetters` and `discardDeadLetter`. */
const LIST_DEAD_LETTERS = 'leyyo.broker.list-dead-letters';
const DISCARD_DEAD_LETTER = 'leyyo.broker.discard-dead-letter';

/** A publish of an isolated worker, as it crosses to the main thread. */
interface RelayedPublish {
  /** The broker; `main` when left out. */
  readonly broker: string | undefined;
  readonly topic: MessagingTarget;
  readonly inputs: readonly PublishInput[];
  /** A publish to Leyyo's own topics (`$leyyo.publish`). */
  readonly isLeyyo: boolean;
}

/** An `ensureTopics` of an isolated worker, as it crosses to the main thread. */
interface RelayedEnsureTopics {
  readonly broker: string | undefined;
  readonly topics: readonly string[];
}

/** A `replay` of an isolated worker, as it crosses to the main thread. */
interface RelayedReplay {
  readonly broker: string | undefined;
  readonly topic: string;
  readonly options: ReplayOptions;
}

/** A `listDeadLetters` of an isolated worker, as it crosses to the main thread. */
interface RelayedList {
  readonly broker: string | undefined;
  readonly topic: string;
  readonly options: DeadLetterListOptions;
}

/** A `discardDeadLetter` of an isolated worker, as it crosses to the main thread. */
interface RelayedDiscard {
  readonly broker: string | undefined;
  readonly topic: string;
  readonly selection: DeadLetterSelection;
}

/**
 * The broker calls of an isolated worker (common-1463, common-1683): a worker opens no broker
 * connection of its own; each publish, `ensureTopics` and `replay` goes to the main thread as a
 * message (`isolated.relay` of `@leyyo/core`), which runs it on its open broker of the same name,
 * in the context of the call (its correlation id, trace and propagated fields go into the headers
 * there), and answers its result or its error. An abort of the worker's call rejects the worker's
 * wait only: what the main thread already began runs to its end (the user's decision, 2026-12-02),
 * so a message the worker aborted may still go out.
 * @internal
 */
export interface BrokerRelay {
  /** Whether broker calls are relayed: this thread is an isolated worker. */
  readonly isActive: boolean;
  /**
   * Sends a publish to the main thread and waits for it. The data crosses as the JSON the broker
   * would send, so it is published as it would be in the worker.
   * @throws {BaseError} The error of the publish on the main thread, revived as its class.
   */
  publish(
    broker: string | undefined,
    topic: MessagingTarget,
    inputs: readonly PublishInput[],
    isLeyyo: boolean,
  ): Promise<void>;
  /**
   * Creates the missing topics on the main thread's broker of the name and waits for it.
   * @throws {BaseError} The error of `ensureTopics` on the main thread, revived as its class.
   */
  ensureTopics(broker: string | undefined, topics: readonly string[]): Promise<void>;
  /**
   * Moves the dead letters of a topic back on the main thread's broker of the name and answers
   * what it did.
   * @throws {BaseError} The error of `replay` on the main thread, revived as its class.
   */
  replay(broker: string | undefined, topic: string, options: ReplayOptions): Promise<ReplayResult>;
  /**
   * Lists the dead letters of a topic on the main thread's broker of the name.
   * @throws {BaseError} The error of `listDeadLetters` on the main thread, revived as its class.
   */
  listDeadLetters(
    broker: string | undefined,
    topic: string,
    options: DeadLetterListOptions,
  ): Promise<DeadLetterPage>;
  /**
   * Discards a dead letter on the main thread's broker of the name.
   * @throws {BaseError} The error of `discardDeadLetter` on the main thread, revived as its class.
   */
  discardDeadLetter(
    broker: string | undefined,
    topic: string,
    selection: DeadLetterSelection,
  ): Promise<DeadLetter>;
  /**
   * Registers the main thread's side (`leyyo.broker.publish`, `leyyo.broker.ensure-topics`,
   * `leyyo.broker.replay`, `leyyo.broker.list-dead-letters`,
   * `leyyo.broker.discard-dead-letter`), running the calls on the broker `find` answers; `BrokerHost` does it at
   * bootstrap and removes it at shutdown with the function answered.
   */
  serve(find: (name: string | undefined) => BrokerBase): () => void;
}

class BrokerRelayImpl implements BrokerRelay {
  private _find: ((name: string | undefined) => BrokerBase) | undefined;

  get isActive(): boolean {
    return isolated.isWorker;
  }

  async publish(
    broker: string | undefined,
    topic: MessagingTarget,
    inputs: readonly PublishInput[],
    isLeyyo: boolean,
  ): Promise<void> {
    const call: RelayedPublish = {
      broker,
      topic,
      inputs: inputs.map((i) => ({
        ...i,
        data: this._json(i.data),
        // A time crosses as epoch milliseconds, whatever the relay does with a Date.
        ...(i.deadline instanceof Date ? { deadline: i.deadline.getTime() } : {}),
      })),
      isLeyyo,
    };
    await isolated.relay.call(PUBLISH, call);
  }

  async ensureTopics(broker: string | undefined, topics: readonly string[]): Promise<void> {
    const call: RelayedEnsureTopics = { broker, topics: [...topics] };
    await isolated.relay.call(ENSURE_TOPICS, call);
  }

  async replay(
    broker: string | undefined,
    topic: string,
    options: ReplayOptions,
  ): Promise<ReplayResult> {
    const call: RelayedReplay = { broker, topic, options: { ...options } };
    // The main thread's handler answers the `ReplayResult` of the broker.
    return (await isolated.relay.call(REPLAY, call)) as ReplayResult;
  }

  async listDeadLetters(
    broker: string | undefined,
    topic: string,
    options: DeadLetterListOptions,
  ): Promise<DeadLetterPage> {
    const call: RelayedList = { broker, topic, options: { ...options } };
    // The main thread's handler answers the `DeadLetterPage` of the broker.
    return (await isolated.relay.call(LIST_DEAD_LETTERS, call)) as DeadLetterPage;
  }

  async discardDeadLetter(
    broker: string | undefined,
    topic: string,
    selection: DeadLetterSelection,
  ): Promise<DeadLetter> {
    const call: RelayedDiscard = { broker, topic, selection: { ...selection } };
    // The main thread's handler answers the `DeadLetter` of the broker.
    return (await isolated.relay.call(DISCARD_DEAD_LETTER, call)) as DeadLetter;
  }

  serve(find: (name: string | undefined) => BrokerBase): () => void {
    this._find = find;
    const removers = [
      isolated.relay.register(PUBLISH, this._publish),
      isolated.relay.register(ENSURE_TOPICS, this._ensureTopics),
      isolated.relay.register(REPLAY, this._replay),
      isolated.relay.register(LIST_DEAD_LETTERS, this._listDeadLetters),
      isolated.relay.register(DISCARD_DEAD_LETTER, this._discardDeadLetter),
    ];
    return () => {
      removers.forEach((remove) => {
        remove();
      });
    };
  }

  /**
   * The main thread's side of a publish: one function, so a second host registers the same
   * handler. The signal of the relayed call is never passed on: an abort of the worker's call
   * never stops a publish the main thread began (the user's decision, 2026-12-02), as a message
   * half sent cannot be taken back.
   */
  private readonly _publish = async (payload: unknown): Promise<void> => {
    // The payload is the worker's own `RelayedPublish`.
    const call = payload as RelayedPublish;
    const broker = this._broker(call.broker);
    if (call.isLeyyo) {
      for (const input of call.inputs) {
        await broker.$leyyo.publish(call.topic as string, input);
      }
      return;
    }
    await broker.publishMany(call.topic, call.inputs);
  };

  /** The main thread's side of `ensureTopics`; an abort of the worker's call never stops it. */
  private readonly _ensureTopics = async (payload: unknown): Promise<void> => {
    // The payload is the worker's own `RelayedEnsureTopics`.
    const call = payload as RelayedEnsureTopics;
    await this._broker(call.broker).ensureTopics(call.topics);
  };

  /** The main thread's side of `replay`; an abort of the worker's call never stops it. */
  private readonly _replay = async (payload: unknown): Promise<ReplayResult> => {
    // The payload is the worker's own `RelayedReplay`.
    const call = payload as RelayedReplay;
    return this._broker(call.broker).replay(call.topic, call.options);
  };

  /** The main thread's side of `listDeadLetters`. */
  private readonly _listDeadLetters = async (payload: unknown): Promise<DeadLetterPage> => {
    // The payload is the worker's own `RelayedList`.
    const call = payload as RelayedList;
    return this._broker(call.broker).listDeadLetters(call.topic, call.options);
  };

  /** The main thread's side of `discardDeadLetter`; an abort of the worker's call never stops it. */
  private readonly _discardDeadLetter = async (payload: unknown): Promise<DeadLetter> => {
    // The payload is the worker's own `RelayedDiscard`.
    const call = payload as RelayedDiscard;
    return this._broker(call.broker).discardDeadLetter(call.topic, call.selection);
  };

  /** The main thread's broker of the name, as the host finds it. */
  private _broker(name: string | undefined): BrokerBase {
    return (this._find as (name: string | undefined) => BrokerBase)(name);
  }

  /** The data as the JSON the broker writes, parsed again: what crosses is what would be sent. */
  private _json(data: unknown): unknown {
    // JSON has no text for these (the broker would send none either); the rest round-trips.
    if (data === undefined || typeof data === 'function' || typeof data === 'symbol') {
      return undefined;
    }
    return JSON.parse(JSON.stringify(data)) as unknown;
  }
}

/**
 * The relay of the broker's calls in an isolated worker.
 * @internal
 */
export const brokerRelay: BrokerRelay = new BrokerRelayImpl();
