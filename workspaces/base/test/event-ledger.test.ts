import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { logger } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { cache } from '@leyyo/cache';
import { CacheMemory } from '@leyyo/cache/testing';
import { brokers } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';
import {
  createCacheEventLedger,
  createMemoryEventLedger,
  type BrokerEventLedger,
} from '../src/event-ledger.ts';

const TOPIC = 'orders.order-placed';

/** A message the outbox's relay published. */
function relayed(eventId: string): { data: object; headers: Record<string, string> } {
  return { data: {}, headers: { 'event-id': eventId } };
}

afterEach(() => {
  brokers.$testReset();
  cache.$testReset();
});

describe('events of the outbox (outbox-65)', () => {
  test('[broker-t450] a second message of an event a group settled is dropped for that group only', async () => {
    const broker = BrokerMemory.create().configure({}).attach();
    await broker.connect();
    let billing = 0;
    let mails = 0;
    await broker.subscribe({
      topics: TOPIC,
      purpose: 'billing',
      handler: () => {
        billing++;
        return Promise.resolve();
      },
    });
    await broker.subscribe({
      topics: TOPIC,
      purpose: 'mails',
      handler: () => {
        mails++;
        return Promise.resolve();
      },
    });
    const lines = logger.$testCapture();
    await broker.publish(TOPIC, relayed('e-1'));
    await broker.drain();
    await broker.publish(TOPIC, relayed('e-1'));
    await broker.drain();
    // Each group runs the event once; the copy is dropped in both.
    assert.equal(billing, 1);
    assert.equal(mails, 1);
    assert.equal(
      lines.filter(
        (l) =>
          l.message === 'a message whose event was settled or runs in another delivery is dropped',
      ).length,
      2,
    );
    await broker.publish(TOPIC, relayed('e-2'));
    await broker.drain();
    assert.equal(billing, 2);
    await broker.close();
  });

  test('[broker-t451] a message without event-id, an eventWindowMs of 0 and a dead-lettered event: as the ledger says', async () => {
    const broker = BrokerMemory.create().configure({}).attach();
    await broker.connect();
    let runs = 0;
    await broker.subscribe({
      topics: TOPIC,
      purpose: 'billing',
      retries: 0,
      handler: () => {
        runs++;
        return runs === 3 ? Promise.reject(new Error('down')) : Promise.resolve();
      },
    });
    await broker.publish(TOPIC, { data: {} });
    await broker.publish(TOPIC, { data: {} });
    await broker.drain();
    assert.equal(runs, 2);
    // The third run fails into the dead letters: settled, so its copy is dropped.
    await broker.publish(TOPIC, relayed('e-dead'));
    await broker.drain();
    assert.equal(broker.native.get(`${TOPIC}.dlq`)?.length, 1);
    await broker.publish(TOPIC, relayed('e-dead'));
    await broker.drain();
    assert.equal(runs, 3);
    await broker.close();
    brokers.$testReset();

    const off = BrokerMemory.create().configure({ eventWindowMs: 0 }).attach();
    await off.connect();
    let offRuns = 0;
    await off.subscribe({
      topics: TOPIC,
      purpose: 'billing',
      handler: () => {
        offRuns++;
        return Promise.resolve();
      },
    });
    await off.publish(TOPIC, relayed('e-1'));
    await off.drain();
    await off.publish(TOPIC, relayed('e-1'));
    await off.drain();
    assert.equal(offRuns, 2);
    await off.close();
  });

  test('[broker-t452] a ledger in a cache connection drops the copy another broker (pod) settled; an unknown cache stops the subscribe', async () => {
    const events = CacheMemory.create('events').configure({}).attach();
    await events.connect();
    const first = BrokerMemory.create('pod-a').configure({ eventLedger: 'events' }).attach();
    const second = BrokerMemory.create('pod-b').configure({ eventLedger: 'events' }).attach();
    await first.connect();
    await second.connect();
    let runs = 0;
    for (const broker of [first, second]) {
      await broker.subscribe({
        topics: TOPIC,
        purpose: 'billing',
        handler: () => {
          runs++;
          return Promise.resolve();
        },
      });
    }
    await first.publish(TOPIC, relayed('e-1'));
    await first.drain();
    await second.publish(TOPIC, relayed('e-1'));
    await second.drain();
    assert.equal(runs, 1);
    // The ledger's key is in the cache, under the prefix of the cache connection.
    assert.equal(
      [...events.native.entries.keys()].filter((k) => k.includes(`leyyo-event:${TOPIC}:`)).length,
      1,
    );

    const lost = BrokerMemory.create('pod-c').configure({ eventLedger: 'missing' }).attach();
    await lost.connect();
    assert.equal(
      await testTool.rejectionCodeOf(() =>
        lost.subscribe({ topics: TOPIC, purpose: 'billing', handler: () => Promise.resolve() }),
      ),
      'leyyo.cache.not-found',
    );
    await first.close();
    await second.close();
    await lost.close();
    await events.close();
  });
});

const wait = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

/**
 * A delivery outruns its claim (`holdMs`), another claims the event, and the first releases late:
 * the second's claim stays, and only its own release frees it. Answers the claim of a delivery
 * after that release.
 */
async function lateRelease(ledger: BrokerEventLedger, holdMs: number): Promise<string | undefined> {
  const first = await ledger.claim(TOPIC, 'billing', 'e-1', holdMs);
  assert.ok(first !== undefined);
  assert.ok(first.startsWith('held:'));
  assert.equal(await ledger.claim(TOPIC, 'billing', 'e-1', holdMs), undefined);
  await wait(holdMs + 100);
  const second = await ledger.claim(TOPIC, 'billing', 'e-1', 60_000);
  assert.ok(second !== undefined && second !== first);
  await ledger.release(TOPIC, 'billing', 'e-1', first);
  assert.equal(await ledger.claim(TOPIC, 'billing', 'e-1', 60_000), undefined);
  await ledger.release(TOPIC, 'billing', 'e-1', second);
  return ledger.claim(TOPIC, 'billing', 'e-1', 60_000);
}

describe('releases of the event ledger (cache-195)', () => {
  test('[broker-t458] the memory ledger: a late release never frees the claim another delivery took', async () => {
    assert.notEqual(await lateRelease(createMemoryEventLedger(), 5), undefined);
  });

  test('[broker-t459] the cache ledger: a late release never frees the claim another pod took', async () => {
    const events = CacheMemory.create('events').configure({}).attach();
    await events.connect();
    const ledger = await createCacheEventLedger('main', 'events', 'memory');
    assert.notEqual(await lateRelease(ledger, 1000), undefined);
    await events.close();
  });

  test('[broker-t460] a failed try given back releases its own claim, so the next delivery of the event runs', async () => {
    const events = CacheMemory.create('events').configure({}).attach();
    await events.connect();
    const broker = BrokerMemory.create().configure({ eventLedger: 'events' }).attach();
    await broker.connect();
    let runs = 0;
    const subscription = await broker.subscribe({
      topics: TOPIC,
      purpose: 'billing',
      mode: 'push',
      retries: 2,
      retryDelayMs: 10,
      handler: () => {
        runs++;
        return runs === 1 ? Promise.reject(new Error('down')) : Promise.resolve();
      },
    });
    const deliver = (deliveryCount: number) =>
      subscription.deliver(TOPIC, [
        { value: '{}', headers: { 'event-id': 'e-back' }, deliveryCount },
      ]);
    try {
      assert.equal((await deliver(1))[0]?.isAcked, false);
      // Given back: the claim is gone, so the next delivery claims the event and runs.
      assert.equal([...events.native.entries.keys()].filter((k) => k.includes('e-back')).length, 0);
      assert.equal((await deliver(2))[0]?.isAcked, true);
      assert.equal(runs, 2);
      // Settled: a third copy is dropped.
      assert.equal((await deliver(1))[0]?.isAcked, true);
      assert.equal(runs, 2);
    } finally {
      await subscription.stop();
      await broker.close();
      await events.close();
    }
  });
});
