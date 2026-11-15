// Helpers shared by the tests of this package.
import {
  BrokerAuthenticationError,
  type BrokerErrorClass,
  BrokerMessageTooLargeError,
  type BrokerOptions,
  BrokerQuotaError,
  BrokerSetup,
  BrokerTimeoutError,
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

/** A memory broker whose open fails while `failOpen` is set. */
export class FlakyBroker extends BrokerMemory {
  failOpen: Error | undefined;

  /** The setup of a flaky broker. */
  static flaky(name?: string): BrokerSetup<FlakyBroker, BrokerMemoryOptions> {
    return new BrokerSetup<FlakyBroker, BrokerMemoryOptions>(
      name,
      (settings, n) => new FlakyBroker(n, settings),
      undefined,
    );
  }

  protected override open(): Promise<void> {
    return this.failOpen === undefined ? super.open() : Promise.reject(this.failOpen);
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

  protected override async send(topic: string, messages: readonly WireMessage[]): Promise<void> {
    await this.sendGate;
    if (this.failSend !== undefined) {
      throw this.failSend;
    }
    await super.send(topic, messages);
  }

  protected override async open(): Promise<void> {
    await this.openGate;
    await super.open();
  }

  protected override async consume(options: WireConsumerOptions): Promise<WireConsumer> {
    await this.consumeGate;
    const consumer = await super.consume(options);
    this.running++;
    return {
      stop: async () => {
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
