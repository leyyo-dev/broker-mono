import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import { brokers, type BrokerMessage, type CloudEventsMode } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';

afterEach(() => {
  brokers.$testReset();
});

/** A connected memory broker writing CloudEvents in `mode`, and the messages its listener got. */
async function open(mode: CloudEventsMode, topic: string) {
  const broker = BrokerMemory.create().configure({ cloudEvents: mode }).attach();
  await broker.connect();
  const got: BrokerMessage[] = [];
  await broker.subscribe({
    topics: topic,
    purpose: 'reading',
    handler: (message) => {
      got.push(message);
      return Promise.resolve();
    },
  });
  return { broker, got };
}

describe('CloudEvents', () => {
  test('[broker-t467] binary mode writes the attributes as headers next to the JSON data', async () => {
    const { broker, got } = await open('binary', 'orders.order-placed');
    await broker.publish('orders.order-placed', {
      data: { id: 'o-1' },
      dataVersion: 2,
      type: 'company.orders.OrderPlaced',
    });
    await broker.drain();
    const [wire] = broker.native.get('orders.order-placed') ?? [];
    assert.ok(wire !== undefined);
    assert.equal(wire.value, '{"id":"o-1"}');
    assert.equal(wire.headers['ce-specversion'], '1.0');
    assert.equal(wire.headers['ce-type'], 'company.orders.OrderPlaced');
    assert.equal(wire.headers['ce-dataversion'], '2');
    assert.match(wire.headers['ce-id'] ?? '', /^[0-9a-f-]{36}$/);
    assert.ok(!Number.isNaN(Date.parse(wire.headers['ce-time'] ?? '')));
    testMatch.same(
      got.map((m) => [m.data, m.dataVersion]),
      [[{ id: 'o-1' }, 2]],
    );
    await assert.rejects(
      broker.publish('orders.order-placed', { data: 1, headers: { 'ce-type': 'x' } }),
      testMatch.error({ code: 'leyyo.broker.reserved-header' }),
    );
  });

  test('[broker-t468] structured mode writes one JSON event; the listener gets its data and attributes', async () => {
    const { broker, got } = await open('structured', 'orders.order-shipped');
    await broker.publish('orders.order-shipped', { data: { id: 'o-2' }, dataVersion: 3 });
    await broker.drain();
    const [wire] = broker.native.get('orders.order-shipped') ?? [];
    assert.ok(wire !== undefined);
    assert.equal(wire.headers['content-type'], 'application/cloudevents+json');
    const event = JSON.parse(String(wire.value)) as Record<string, unknown>;
    testMatch.same(
      [event['specversion'], event['type'], event['dataversion'], event['data']],
      ['1.0', 'orders.order-shipped', '3', { id: 'o-2' }],
    );
    const [message] = got;
    assert.ok(message !== undefined);
    testMatch.same([message.data, message.dataVersion], [{ id: 'o-2' }, 3]);
    assert.equal(message.headers['ce-type'], 'orders.order-shipped');
  });

  test('[broker-t469] a listener reads CloudEvents of other producers, in both modes', async () => {
    const { broker, got } = await open('off', 'devices.reading-taken');
    await broker.publish('devices.reading-taken', { data: 0 });
    broker.native.get('devices.reading-taken')?.push(
      {
        value: '{"celsius":21}',
        headers: { 'ce-specversion': '1.0', 'ce-type': 'reading', 'ce-dataversion': '4' },
      },
      {
        value: JSON.stringify({
          specversion: '1.0',
          type: 'reading',
          id: 'r-1',
          data: { celsius: 22 },
        }),
        headers: { 'content-type': 'application/cloudevents+json; charset=utf-8' },
      },
    );
    await broker.publish('devices.reading-taken', { data: 1 });
    await broker.drain();
    testMatch.same(
      got.map((m) => [m.data, m.dataVersion]),
      [
        [0, 1],
        [{ celsius: 21 }, 4],
        [{ celsius: 22 }, 1],
        [1, 1],
      ],
    );
  });
});
