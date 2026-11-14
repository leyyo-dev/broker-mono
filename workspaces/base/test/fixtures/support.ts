// Helpers shared by the tests of this package.
import { BrokerSetup, type BrokerOptions } from '@leyyo/broker';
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
