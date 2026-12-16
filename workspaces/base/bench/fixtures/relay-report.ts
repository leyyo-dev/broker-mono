import { Fqn, Isolated } from '@leyyo/core';
import { brokers } from '@leyyo/broker';

/** A class the bench runs in an isolated worker: its publishes go to the main thread's broker. */
@Isolated()
@Fqn('broker-bench.RelayReport')
export class RelayReport {
  /** Does nothing: the cost of the worker alone, taken off the publishes. */
  idle(): Promise<void> {
    return Promise.resolve();
  }

  /** Publishes `count` messages, each awaited before the next. */
  async publishOneByOne(count: number): Promise<void> {
    const broker = brokers.get();
    for (let index = 0; index < count; index++) {
      await broker.publish('rentals.bike-rented', { data: { index } });
    }
  }

  /** Starts `count` publishes at once and awaits them all. */
  async publishAtOnce(count: number): Promise<void> {
    const broker = brokers.get();
    await Promise.all(
      Array.from({ length: count }, (_, index) =>
        broker.publish('rentals.bike-rented', { data: { index } }),
      ),
    );
  }
}
