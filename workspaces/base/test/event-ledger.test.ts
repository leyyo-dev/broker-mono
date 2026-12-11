import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { logger } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { cache } from '@leyyo/cache';
import { CacheMemory } from '@leyyo/cache/testing';
import { brokers } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';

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
