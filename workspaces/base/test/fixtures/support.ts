// Helpers shared by the tests of this package.
import {
  type BrokerErrorClass,
  BrokerMessageTooLargeError,
  type BrokerOptions,
  BrokerQuotaError,
  BrokerSetup,
  BrokerTimeoutError,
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

/** A memory broker whose sends fail with `failSend`, mapped by the codes a driver would read. */
export class RefusingBroker extends BrokerMemory {
  failSend: Error | undefined;

  /** The setup of a refusing broker. */
  static refusing(name?: string): BrokerSetup<RefusingBroker, BrokerMemoryOptions> {
    return new BrokerSetup<RefusingBroker, BrokerMemoryOptions>(
      name,
      (settings, n) => new RefusingBroker(n, settings),
      undefined,
    );
  }

  protected override send(topic: string, messages: readonly WireMessage[]): Promise<void> {
    return this.failSend === undefined
      ? super.send(topic, messages)
      : Promise.reject(this.failSend);
  }

  protected override errorClassOf(e: unknown): BrokerErrorClass | undefined {
    const code = (e as { code?: unknown }).code;
    return code === 'quota'
      ? BrokerQuotaError
      : code === 'timeout'
        ? BrokerTimeoutError
        : code === 'size'
          ? BrokerMessageTooLargeError
          : undefined;
  }
}
