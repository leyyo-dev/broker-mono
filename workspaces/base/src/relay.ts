import { isolated, type MessagingTarget } from '@leyyo/core';
import type { BrokerBase, PublishInput } from './base.ts';

/** The name of the broker's relay (`isolated.relay` of `@leyyo/core`). */
const RELAY_NAME = 'leyyo.broker.publish';

/** A publish of an isolated worker, as it crosses to the main thread. */
interface RelayedPublish {
  /** The broker; `main` when left out. */
  readonly broker: string | undefined;
  readonly topic: MessagingTarget;
  readonly inputs: readonly PublishInput[];
  /** A publish to Leyyo's own topics (`$leyyo.publish`). */
  readonly isLeyyo: boolean;
}

/**
 * The publishes of an isolated worker (common-1463): a worker opens no broker connection of its
 * own; each publish goes to the main thread as a message (`isolated.relay` of `@leyyo/core`),
 * which publishes it on its open broker of the same name, in the context of the call (its
 * correlation id, trace and propagated fields go into the headers there), and answers its error.
 * @internal
 */
export interface BrokerRelay {
  /** Whether publishes are relayed: this thread is an isolated worker. */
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
   * Registers the main thread's side, publishing on the broker `find` answers; `BrokerHost` does
   * it at bootstrap and removes it at shutdown with the function answered.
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
      inputs: inputs.map((i) => ({ ...i, data: this._json(i.data) })),
      isLeyyo,
    };
    await isolated.relay.call(RELAY_NAME, call);
  }

  serve(find: (name: string | undefined) => BrokerBase): () => void {
    this._find = find;
    return isolated.relay.register(RELAY_NAME, this._handle);
  }

  /** The main thread's side: one function, so a second host registers the same handler. */
  private readonly _handle = async (payload: unknown): Promise<void> => {
    // The payload is the worker's own `RelayedPublish`.
    const call = payload as RelayedPublish;
    const broker = (this._find as (name: string | undefined) => BrokerBase)(call.broker);
    if (call.isLeyyo) {
      for (const input of call.inputs) {
        await broker.$leyyo.publish(call.topic as string, input);
      }
      return;
    }
    await broker.publishMany(call.topic, call.inputs);
  };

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
 * The relay of the broker's publishes.
 * @internal
 */
export const brokerRelay: BrokerRelay = new BrokerRelayImpl();
