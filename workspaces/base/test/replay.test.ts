import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { DeveloperError, tasks } from '@leyyo/core';
import {
  brokerReplayTask,
  brokers,
  BrokerReplayEndedError,
  type BrokerMessage,
} from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';

let broker: BrokerMemory;
const handled: BrokerMessage[] = [];
let isBroken = true;

beforeAll(async () => {
  broker = BrokerMemory.create().configure({ retries: 0 }).attach();
  await broker.connect();
  await broker.subscribe({
    topics: 'orders.order-created',
    purpose: 'billing',
    handler: (m) => {
      if (isBroken) {
        return Promise.reject(new Error('broken'));
      }
      handled.push(m);
      return Promise.resolve();
    },
  });
});

afterAll(async () => {
  await broker.close();
  brokers.$testReset();
});

const codeOf = async (work: () => Promise<unknown>): Promise<string | undefined> => {
  try {
    await work();
  } catch (e) {
    return e instanceof DeveloperError ? e.code : String(e);
  }
  return undefined;
};

describe('[13.1] replay', () => {
  it('[13.1.1] a limit moves that many; the rest stays for the next replay', async () => {
    for (const data of [1, 2, 3]) {
      await broker.publish('orders.order-created', { data });
    }
    await broker.drain();
    isBroken = false;
    expect(await broker.replay('orders.order-created', { limit: 2, idleMs: 50 })).toEqual({
      topic: 'orders.order-created',
      moved: 2,
    });
    await broker.drain();
    expect(handled.map((m) => m.data)).toEqual([1, 2]);
    expect((await broker.replay('orders.order-created', { idleMs: 50 })).moved).toBe(1);
    await broker.drain();
    expect(handled.map((m) => m.data)).toEqual([1, 2, 3]);
  });

  it('[13.1.2] a .dlq topic or a wrong option is a developer error', async () => {
    expect(await codeOf(() => broker.replay('orders.order-created.dlq'))).toBe(
      'leyyo.broker.invalid-topic',
    );
    expect(await codeOf(() => broker.replay('orders.order-created', { limit: 0 }))).toBe(
      'leyyo.broker.invalid-options',
    );
    expect(new BrokerReplayEndedError({ broker: 'main', topic: 't' }).message).toContain('t');
  });
});

describe('[13.2] the task broker.replay', () => {
  it('[13.2.1] is defined, and moves the dead letters of the topics it is given', async () => {
    expect(tasks.find('broker.replay')?.description).toBe(
      'Moves the dead letters of topics back to them',
    );
    isBroken = true;
    await broker.publish('orders.order-created', { data: 4 });
    await broker.drain();
    isBroken = false;
    const write = vi.spyOn(process.stdout, 'write').mockImplementation(() => true);
    try {
      await brokerReplayTask.run(['orders.order-created', '--broker', 'main', '--idle-ms=50']);
      expect(String(write.mock.calls[0]?.[0])).toBe(
        'broker.replay: 1 dead letters moved back to orders.order-created\n',
      );
    } finally {
      write.mockRestore();
    }
    await broker.drain();
    expect(handled.map((m) => m.data)).toEqual([1, 2, 3, 4]);
  });

  it('[13.2.2] refuses no topic, unknown flags and numbers that are not positive', async () => {
    for (const args of [[], ['t.x', '--force'], ['t.x', '--limit', '0'], ['t.x', '--broker']]) {
      expect(await codeOf(() => brokerReplayTask.run(args))).toBe(
        'leyyo.broker.replay.invalid-argument',
      );
    }
  });
});

describe('[13.3] credentials', () => {
  it('[13.3.1] a dead letter and its replay keep no credential headers', async () => {
    isBroken = true;
    await broker.publish('orders.order-created', {
      data: 5,
      headers: { Authorization: 'Bearer t-1', cookie: 's=1', 'X-Api-Key': 'k-1', tenant: 't-1' },
    });
    await broker.drain();
    const dead = broker.native.get('orders.order-created.dlq') ?? [];
    const headers = dead.at(-1)?.headers ?? {};
    expect(Object.keys(headers).map((i) => i.toLowerCase())).not.toContain('authorization');
    expect(headers['cookie']).toBeUndefined();
    expect(headers['X-Api-Key']).toBeUndefined();
    expect(headers['tenant']).toBe('t-1');
    // A dead letter written before credentials were dropped loses them on its replay.
    dead.push({ value: '6', headers: { authorization: 'Bearer t-2', tenant: 't-2' } });
    isBroken = false;
    expect((await broker.replay('orders.order-created', { idleMs: 50 })).moved).toBe(2);
    await broker.drain();
    expect(handled.slice(-2).map((m) => m.headers)).toEqual([
      expect.objectContaining({ tenant: 't-1' }),
      expect.objectContaining({ tenant: 't-2' }),
    ]);
    for (const message of handled.slice(-2)) {
      expect(message.headers['authorization']).toBeUndefined();
      expect(message.headers['Authorization']).toBeUndefined();
    }
  });
});
