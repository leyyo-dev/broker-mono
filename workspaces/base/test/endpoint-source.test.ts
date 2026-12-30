import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  HookSet,
  hub,
  logger,
  messagingHookTool,
  sourceHooks,
  type MessagingEndpoint,
  type MessagingHook,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { MemoryHub } from '@leyyo/common-testing';
import { brokers, type BrokerBase } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';
import { openMemory } from './fixtures/support.ts';

const EARLY = 'leyyo.core.hub.endpoints.early';

/** Counts how often the endpoints of a broker are read again. */
function countReads(broker: BrokerBase): { count: number } {
  const reads = { count: 0 };
  const view = broker.$leyyo as { endpoints: BrokerBase['$leyyo']['endpoints'] };
  const read = view.endpoints;
  view.endpoints = () => {
    reads.count += 1;
    return read();
  };
  return reads;
}

/** What a hook was told as declared: `role target`, sorted. */
function told(events: readonly MessagingEndpoint[]): string[] {
  return events.map((e) => `${e.role} ${e.target}`).sort();
}

afterEach(async () => {
  await hub.stop();
  hub.$testReset();
  brokers.$testReset();
  sourceHooks.$testReset();
  messagingHookTool.$testReset();
  logger.$testReset();
});

describe('endpoints read again for a late hook (leyyo/common-mono docs/hooks.md, section 7.1)', () => {
  test('[broker-t559] a hook attached after the consumers subscribed and the producers were declared learns them from the brokers, with no warning of lost endpoints', async () => {
    const lines = logger.$testCapture();
    const broker = await openMemory('late');
    const subscription = await broker.subscribe({
      topics: ['orders.order-created', 'orders.order-paid'],
      purpose: 'invoice-generator',
      reason: 'bills every order',
      handler: () => Promise.resolve(),
    });
    broker.declare('orders.order-shipped');
    const reads = countReads(broker);
    const declared: MessagingEndpoint[] = [];
    brokers.hook({ endpointDeclared: (e) => void declared.push(e) });
    await testTool.settle();
    assert.equal(reads.count, 1);
    testMatch.same(told(declared), [
      'reader orders.order-created',
      'reader orders.order-paid',
      'writer orders.order-shipped',
    ]);
    testMatch.like(
      declared.find((e) => e.target === 'orders.order-created'),
      {
        area: 'broker',
        tech: 'memory',
        source: 'late',
        group: testMatch.text(/\.invoice-generator$/),
        mode: 'shared',
        purpose: 'invoice-generator',
        reason: 'bills every order',
        kind: 'declared',
      },
    );
    testMatch.same(
      lines.filter((l) => l.error?.code === EARLY),
      [],
    );
    // Read once: a second hook takes what is declared from then on.
    brokers.hook({});
    await testTool.settle();
    assert.equal(reads.count, 1);
    await subscription.stop();
    await broker.close();
  });

  test('[broker-t560] with no hook of the area nothing is read again and nothing is told, whatever else is attached', async () => {
    const lines = logger.$testCapture();
    const broker = await openMemory('silent');
    const subscription = await broker.subscribe({
      topics: 'orders.order-created',
      purpose: 'billing',
      handler: () => Promise.resolve(),
    });
    broker.declare('orders.order-paid');
    await broker.publish('orders.order-created', { data: { id: 1 } });
    await broker.drain();
    const reads = countReads(broker);
    // A hook of another area raises the attach signal; the broker area still has none.
    new HookSet<MessagingHook>('queue', '@leyyo/broker-test').add({});
    await testTool.settle();
    assert.equal(reads.count, 0);
    testMatch.same(
      lines.filter((l) => l.error?.code === EARLY),
      [],
    );
    await subscription.stop();
    await broker.close();
  });

  test('[broker-t561] only what lives is read again: not a consumer that stopped, a producer that only published, or a closed broker', async () => {
    const lines = logger.$testCapture();
    const broker = await openMemory('living');
    const closed = await openMemory('closed');
    const stopped = await broker.subscribe({
      topics: 'orders.order-created',
      purpose: 'stopped',
      handler: () => Promise.resolve(),
    });
    const subscription = await broker.subscribe({
      topics: 'orders.order-paid',
      purpose: 'billing',
      handler: () => Promise.resolve(),
    });
    await stopped.stop();
    // Published, never declared: it is told as observed with its next message, not as declared.
    await broker.publish('orders.order-cancelled', { data: { id: 1 } });
    await broker.drain();
    broker.declare('orders.order-shipped');
    closed.declare('orders.order-refunded');
    await closed.close();
    const declared: MessagingEndpoint[] = [];
    sourceHooks.hook({ endpointDeclared: (e: MessagingEndpoint) => void declared.push(e) });
    await testTool.settle();
    testMatch.same(told(declared), ['reader orders.order-paid', 'writer orders.order-shipped']);
    testMatch.same(
      lines.filter((l) => l.error?.code === EARLY),
      [],
    );
    await subscription.stop();
    await broker.close();
  });

  test('[broker-t562] a closed broker gives nothing to a late hook; opened again, the writers it declared before the close are read again when the transport of the hub comes', async () => {
    const lines = logger.$testCapture();
    const broker = await openMemory('reopened');
    broker.declare('orders.order-shipped');
    await broker.close();
    testMatch.same(broker.$leyyo.endpoints(), []);
    const declared: MessagingEndpoint[] = [];
    sourceHooks.hook({ endpointDeclared: (e: MessagingEndpoint) => void declared.push(e) });
    await testTool.settle();
    testMatch.same(declared, []);
    // No hook again, as in a process whose hub gets its transport late.
    sourceHooks.$testReset();
    messagingHookTool.$testReset();
    await broker.connect();
    const subscription = await broker.subscribe({
      topics: 'orders.order-paid',
      purpose: 'billing',
      handler: () => Promise.resolve(),
    });
    const central = MemoryHub.create();
    hub.use(central.transport());
    await testTool.settle();
    testMatch.same(
      central.sent
        .filter((s) => s.channel === 'broker.endpoint-declared')
        .map((s) => {
          const data = s.data as MessagingEndpoint;
          return `${data.role} ${data.target}`;
        })
        .sort(),
      ['reader orders.order-paid', 'writer orders.order-shipped'],
    );
    testMatch.same(
      lines.filter((l) => l.error?.code === EARLY),
      [],
    );
    await subscription.stop();
    await broker.close();
  });

  test('[broker-t570] a declared topic stays known to a hook attached later after the broker wrote to more other topics than `maxTopics`', async () => {
    const item = BrokerMemory.create('bounded').configure({ maxTopics: 2 }).attach();
    await item.connect();
    item.declare('orders.order-shipped');
    for (const name of ['orders.order-paid', 'orders.order-packed', 'orders.order-sent']) {
      await item.publish(name, { data: {} });
    }
    const declared: MessagingEndpoint[] = [];
    sourceHooks.hook({ endpointDeclared: (e: MessagingEndpoint) => void declared.push(e) });
    await testTool.settle();
    testMatch.same(told(declared), ['writer orders.order-shipped']);
    await item.close();
  });
});
