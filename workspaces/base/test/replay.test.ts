import { afterAll, beforeAll, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import { DeveloperError, tasks } from '@leyyo/core';
import {
  brokerReplayTask,
  brokers,
  BrokerReplayEndedError,
  BrokerUnavailableError,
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

describe('replay', () => {
  test('[broker-t175] a limit moves that many; the rest stays for the next replay', async () => {
    for (const data of [1, 2, 3]) {
      await broker.publish('orders.order-created', { data });
    }
    await broker.drain();
    isBroken = false;
    testMatch.same(await broker.replay('orders.order-created', { limit: 2, idleMs: 50 }), {
      topic: 'orders.order-created',
      moved: 2,
      expired: 0,
    });
    await broker.drain();
    testMatch.same(
      handled.map((m) => m.data),
      [1, 2],
    );
    assert.equal((await broker.replay('orders.order-created', { idleMs: 50 })).moved, 1);
    await broker.drain();
    testMatch.same(
      handled.map((m) => m.data),
      [1, 2, 3],
    );
  });

  test('[broker-t176] a .dlq topic or a wrong option is a developer error', async () => {
    assert.equal(
      await codeOf(() => broker.replay('orders.order-created.dlq')),
      'leyyo.broker.invalid-topic',
    );
    assert.equal(
      await codeOf(() => broker.replay('orders.order-created', { limit: 0 })),
      'leyyo.broker.invalid-options',
    );
    assert.ok(new BrokerReplayEndedError({ connection: 'main', topic: 't' }).message.includes('t'));
  });
});

describe('the task broker.replay', () => {
  test('[broker-t177] is defined, and moves the dead letters of the topics it is given', async () => {
    assert.equal(
      tasks.find('broker.replay')?.description,
      'Moves the dead letters of topics back to them',
    );
    isBroken = true;
    await broker.publish('orders.order-created', { data: 4 });
    await broker.drain();
    isBroken = false;
    const write = vi.spyOn(process.stdout, 'write').mockImplementation(() => true);
    try {
      await brokerReplayTask.run(['orders.order-created', '--broker', 'main', '--idle-ms=50']);
      assert.equal(
        String(write.mock.calls[0]?.[0]),
        'broker.replay: 1 dead letters moved back to orders.order-created\n',
      );
    } finally {
      write.mockRestore();
    }
    await broker.drain();
    testMatch.same(
      handled.map((m) => m.data),
      [1, 2, 3, 4],
    );
  });

  test('[broker-t178] refuses no topic, unknown flags and numbers that are not positive', async () => {
    for (const args of [[], ['t.x', '--force'], ['t.x', '--limit', '0'], ['t.x', '--broker']]) {
      assert.equal(
        await codeOf(() => brokerReplayTask.run(args)),
        'leyyo.broker.replay.invalid-argument',
      );
    }
  });
});

describe('credentials', () => {
  test('[broker-t179] a dead letter and its replay keep no credential headers', async () => {
    isBroken = true;
    await broker.publish('orders.order-created', {
      data: 5,
      headers: { Authorization: 'Bearer t-1', cookie: 's=1', 'X-Api-Key': 'k-1', tenant: 't-1' },
    });
    await broker.drain();
    const dead = broker.native.get('orders.order-created.dlq') ?? [];
    const headers = dead.at(-1)?.headers ?? {};
    assert.ok(
      !Object.keys(headers)
        .map((i) => i.toLowerCase())
        .includes('authorization'),
    );
    assert.equal(headers['cookie'], undefined);
    assert.equal(headers['X-Api-Key'], undefined);
    assert.equal(headers['tenant'], 't-1');
    // A dead letter written before credentials were dropped loses them on its replay.
    dead.push({ value: '6', headers: { authorization: 'Bearer t-2', tenant: 't-2' } });
    isBroken = false;
    assert.equal((await broker.replay('orders.order-created', { idleMs: 50 })).moved, 2);
    await broker.drain();
    testMatch.like(
      handled.slice(-2).map((m) => m.headers),
      [{ tenant: 't-1' }, { tenant: 't-2' }],
    );
    for (const message of handled.slice(-2)) {
      assert.equal(message.headers['authorization'], undefined);
      assert.equal(message.headers['Authorization'], undefined);
    }
  });
});

describe('a replay whose send fails', () => {
  test('[broker-t406] a dead letter is sent before it leaves the dead letters: one whose send fails stays and the next replay moves it', async () => {
    const own = BrokerMemory.create('replay-send').configure({ retries: 0 }).attach();
    await own.connect();
    const got: unknown[] = [];
    let isFixed = false;
    await own.subscribe({
      topics: 'orders.order-paid',
      purpose: 'billing',
      handler: (m) => {
        if (!isFixed) {
          return Promise.reject(new Error('broken'));
        }
        got.push(m.data);
        return Promise.resolve();
      },
    });
    await own.publish('orders.order-paid', { data: 1 });
    await own.drain();
    isFixed = true;
    const inner = own as unknown as {
      send(topic: string, messages: readonly unknown[]): Promise<void>;
    };
    const send = inner.send.bind(own);
    const refused = vi
      .spyOn(inner, 'send')
      .mockImplementation((topic, messages) =>
        topic === 'orders.order-paid'
          ? Promise.reject(new BrokerUnavailableError({ connection: 'replay-send', op: 'publish' }))
          : send(topic, messages),
      );
    const failed = await own
      .replay('orders.order-paid', { idleMs: 50 })
      .then((r) => r.moved)
      .catch((e: unknown) => e);
    refused.mockRestore();
    await own.drain();
    testMatch.same(got, []);
    assert.notEqual(failed, 1);
    // Not lost: the next replay finds it among the dead letters and moves it once.
    testMatch.same(await own.replay('orders.order-paid', { idleMs: 50 }), {
      topic: 'orders.order-paid',
      moved: 1,
      expired: 0,
    });
    await own.drain();
    testMatch.same(got, [1]);
    await own.close();
  });
});
