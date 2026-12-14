import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  brokers,
  BrokerSetup,
  type BrokerSettings,
  type WireConsumer,
  type WireConsumerOptions,
  type WireMessage,
} from '@leyyo/broker';
import { BrokerMemory, type BrokerMemoryOptions } from '@leyyo/broker/testing';

const TOPIC = 'orders.order-assigned';

/**
 * A memory broker that joins its group as Kafka does: it says the partitions are assigned while the
 * consumer starts, and each message moved back takes a while to send.
 */
class AssigningMemory extends BrokerMemory {
  protected override readonly canAssignPartitions: boolean = true;

  static assigning(): BrokerSetup<AssigningMemory, BrokerMemoryOptions> {
    return new BrokerSetup<AssigningMemory, BrokerMemoryOptions>(
      'assigning',
      (settings: BrokerSettings<BrokerMemoryOptions, BrokerMemoryOptions>, name: string) =>
        new AssigningMemory(name, settings),
      undefined,
    );
  }

  protected override consume(options: WireConsumerOptions): Promise<WireConsumer> {
    options.onAssigned?.(options.topics[0] ?? '', {});
    return super.consume(options);
  }

  protected override async send(topic: string, messages: readonly WireMessage[]): Promise<void> {
    if (topic === TOPIC) {
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    await super.send(topic, messages);
  }
}

afterEach(() => {
  brokers.$testReset();
});

describe('replay of a broker that assigns partitions', () => {
  test('[broker-t455] the wait started by onAssigned is kept: dead letters still coming are all moved', async () => {
    const broker = AssigningMemory.assigning().configure({ retries: 0 }).attach();
    await broker.connect();
    let isBroken = true;
    let handled = 0;
    const consumer = await broker.subscribe({
      topics: TOPIC,
      purpose: 'billing',
      handler: () => {
        if (isBroken) {
          return Promise.reject(new Error('broken'));
        }
        handled++;
        return Promise.resolve();
      },
    });
    for (const data of [1, 2, 3, 4]) {
      await broker.publish(TOPIC, { data });
    }
    await broker.drain();
    isBroken = false;
    // Each move takes 100 ms, under idleMs; a wait lost at the start ended it after 200 ms.
    const result = await broker.replay(TOPIC, { idleMs: 200 });
    assert.equal(result.moved, 4);
    await broker.drain();
    assert.equal(handled, 4);
    await consumer.stop();
  });
});
