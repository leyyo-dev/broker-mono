// Helpers shared by the tests of this package.
import {
  BrokerAuthenticationError,
  type BrokerErrorClass,
  BrokerMessageTooLargeError,
  type BrokerOptions,
  BrokerQuotaError,
  BrokerSetup,
  BrokerTimeoutError,
  BrokerUnavailableError,
  type WireConsumer,
  type WireConsumerOptions,
  type WireMessage,
} from '@leyyo/broker';
import { BrokerMemory, type BrokerMemoryOptions } from '@leyyo/broker/testing';

/** A connected memory broker, attached to the pool. */
export async function openMemory(
  name?: string,
  options: BrokerOptions = {},
): Promise<BrokerMemory> {
  const broker = BrokerMemory.create(name).configure(options).attach();
  await broker.connect();
  return broker;
}

/**
 * A memory broker whose open fails while `failOpen` is set, and whose health question, sends and
 * consumers fail while `isDropped` is set, like a server cut off after it opened.
 */
export class FlakyBroker extends BrokerMemory {
  failOpen: Error | undefined;
  isDropped = false;
  /** The error its consumers fail to start with while set (another than `isDropped`'s). */
  failConsume: Error | undefined;
  /** Holds the next open until it settles, so first operations surely meet while it opens. */
  openGate: Promise<void> | undefined;

  /** The setup of a flaky broker. */
  static flaky(name?: string): BrokerSetup<FlakyBroker, BrokerMemoryOptions> {
    return new BrokerSetup<FlakyBroker, BrokerMemoryOptions>(
      name,
      (settings, n) => new FlakyBroker(n, settings),
      undefined,
    );
  }

  protected override async open(): Promise<void> {
    if (this.failOpen !== undefined) {
      throw this.failOpen;
    }
    const gate = this.openGate;
    this.openGate = undefined;
    await gate;
    return super.open();
  }

  protected override pingServer(): Promise<void> {
    return this.isDropped ? this._dropped('ping') : Promise.resolve();
  }

  protected override send(topic: string, messages: readonly WireMessage[]): Promise<void> {
    return this.isDropped ? this._dropped('publish') : super.send(topic, messages);
  }

  protected override consume(options: WireConsumerOptions): Promise<WireConsumer> {
    if (this.failConsume !== undefined) {
      return Promise.reject(this.failConsume);
    }
    return this.isDropped ? this._dropped('subscribe') : super.consume(options);
  }

  private _dropped(op: string): Promise<never> {
    return Promise.reject(
      new BrokerUnavailableError({ connection: this.name, driver: this.tech, op }),
    );
  }
}

/**
 * A memory broker whose sends fail with `failSend`, mapped by the codes a driver would read; its
 * sends, opens and consumers may also wait for a gate (`sendGate`, `openGate`, `consumeGate`), and
 * its health check asks `answer`.
 */
export class RefusingBroker extends BrokerMemory {
  failSend: Error | undefined;
  /** When set, a send waits for it. */
  sendGate: Promise<void> | undefined;
  /** When set, an open waits for it. */
  openGate: Promise<void> | undefined;
  /** When set, a consumer starts once it settles. */
  consumeGate: Promise<void> | undefined;
  /** When set, closing the connection waits for it (the broker counts as closed meanwhile). */
  closeGate: Promise<void> | undefined;
  /** When set, stopping a wire subscription waits for it. */
  stopGate: Promise<undefined> | undefined;
  /** Consumers started and not stopped. */
  running = 0;
  /** The answer of the server to the health check's question; resolves by default. */
  answer: () => Promise<void> = () => Promise.resolve();

  /** The setup of a refusing broker. */
  static refusing(name?: string): BrokerSetup<RefusingBroker, BrokerMemoryOptions> {
    return new BrokerSetup<RefusingBroker, BrokerMemoryOptions>(
      name,
      (settings, n) => new RefusingBroker(n, settings),
      undefined,
    );
  }

  /** Sends begun, counted before they wait for `sendGate`. */
  sendsBegun = 0;

  protected override async send(topic: string, messages: readonly WireMessage[]): Promise<void> {
    this.sendsBegun++;
    await this.sendGate;
    if (this.failSend !== undefined) {
      throw this.failSend;
    }
    await super.send(topic, messages);
  }

  /** Opens begun, counted before they wait for `openGate`. */
  opensBegun = 0;
  /** What the library throws at the open. */
  failOpen: Error | undefined;

  /** Checks its signal after the gate, as a driver does after loading its SDK. */
  protected override async open(signal?: AbortSignal): Promise<void> {
    this.opensBegun++;
    await this.openGate;
    signal?.throwIfAborted();
    if (this.failOpen !== undefined) {
      throw this.failOpen;
    }
    await super.open();
  }

  /** Forgets the connection at once, as a driver does, then waits for `closeGate`. */
  protected override async disconnect(): Promise<void> {
    await super.disconnect();
    await this.closeGate;
  }

  /** When set, every message carries its signal as `leaseLost`, as a driver that may lose it. */
  lease: AbortController | undefined;
  /** The signals the base handed to the starts of consumers, in order. */
  readonly consumeSignals: (AbortSignal | undefined)[] = [];

  protected override async consume(options: WireConsumerOptions): Promise<WireConsumer> {
    this.consumeSignals.push(options.signal);
    await this.consumeGate;
    const consumer = await super.consume({
      ...options,
      onMessage: (topic, message) =>
        options.onMessage(
          topic,
          this.lease === undefined ? message : { ...message, leaseLost: this.lease.signal },
        ),
    });
    this.running++;
    return {
      stop: async () => {
        await this.stopGate;
        this.running--;
        await consumer.stop();
      },
    };
  }

  protected override pingServer(): Promise<void> {
    return this.answer();
  }

  protected override errorClassOf(e: unknown): BrokerErrorClass | undefined {
    const code = (e as { code?: unknown }).code;
    return code === 'quota'
      ? BrokerQuotaError
      : code === 'timeout'
        ? BrokerTimeoutError
        : code === 'size'
          ? BrokerMessageTooLargeError
          : code === 'auth'
            ? BrokerAuthenticationError
            : undefined;
  }
}
