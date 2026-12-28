import { afterEach, beforeEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { DeveloperError } from '@leyyo/core';
import {
  BrokerDeadLetterAmbiguousError,
  BrokerDeadLetterNotFoundError,
  brokerReplayTask,
  brokers,
  BrokerUnavailableError,
  type DeadLetter,
} from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';

const TOPIC = 'orders.order-placed';

let broker: BrokerMemory;
let isBroken = true;
/** What each group handled, as `<group>:<data>`. */
let handled: string[] = [];

beforeEach(async () => {
  isBroken = true;
  handled = [];
  // Without the ledger, only the header of the replay keeps the other groups from running it.
  broker = BrokerMemory.create().configure({ retries: 0, eventWindowMs: 0 }).attach();
  await broker.connect();
  for (const purpose of ['billing', 'mails']) {
    await broker.subscribe({
      topics: TOPIC,
      purpose,
      handler: (m) => {
        if (isBroken) {
          return Promise.reject(new Error('down'));
        }
        handled.push(`${purpose}:${String(m.data)}`);
        return Promise.resolve();
      },
    });
  }
});

afterEach(async () => {
  await broker.close();
  brokers.$testReset();
});

/** Publishes events that fail in both groups; answers their letters. */
async function fail(...data: number[]): Promise<readonly DeadLetter[]> {
  for (const d of data) {
    await broker.publish(TOPIC, {
      key: 'customer-7',
      data: d,
      headers: { 'event-id': `e-${String(d)}` },
    });
  }
  await broker.drain();
  isBroken = false;
  return (await broker.listDeadLetters(TOPIC)).items;
}

const letterOf = (letters: readonly DeadLetter[], eventId: string, purpose: string): string => {
  const found = letters.find((l) => l.eventId === eventId && l.group?.endsWith(purpose) === true);
  assert.ok(found?.id !== undefined);
  return found.id;
};

const codeOf = async (work: Promise<unknown>): Promise<string | undefined> =>
  work.then(
    () => undefined,
    (e: unknown) => (e instanceof DeveloperError ? e.code : String(e)),
  );

describe('replay of one dead letter', () => {
  test('[broker-t646] a letter that is not the first goes back alone, and only the group it failed in runs it', async () => {
    const letters = await fail(1, 2, 3);
    assert.equal(letters.length, 6);
    const id = letterOf(letters, 'e-2', 'mails');
    assert.deepEqual(await broker.replay(TOPIC, { id }), { topic: TOPIC, moved: 1, expired: 0 });
    await broker.drain();
    assert.deepEqual(handled, ['mails:2']);
    const left = (await broker.listDeadLetters(TOPIC)).items;
    assert.deepEqual(
      left.map((l) => l.id),
      letters.filter((l) => l.id !== id).map((l) => l.id),
    );
    // A replay of all still moves every other one.
    assert.equal((await broker.replay(TOPIC, { idleMs: 50 })).moved, 5);
  });

  test('[broker-t647] an event id that failed in two groups is ambiguous until its group is named', async () => {
    const letters = await fail(1, 2);
    await assert.rejects(broker.replay(TOPIC, { id: 'e-2' }), (e: unknown) => {
      assert.ok(e instanceof BrokerDeadLetterAmbiguousError);
      assert.equal(e.params['count'], 2);
      return true;
    });
    assert.equal((await broker.listDeadLetters(TOPIC)).items.length, 4);
    const group = letters.find((l) => l.group?.endsWith('billing') === true)?.group ?? '';
    assert.equal((await broker.replay(TOPIC, { id: 'e-2', group })).moved, 1);
    await broker.drain();
    assert.deepEqual(handled, ['billing:2']);
  });

  test('[broker-t648] two calls for one letter at once send it once; the second finds it gone', async () => {
    const id = letterOf(await fail(1, 2), 'e-2', 'billing');
    const results = await Promise.allSettled([
      broker.replay(TOPIC, { id }),
      broker.replay(TOPIC, { id }),
    ]);
    assert.deepEqual(
      results.map((r) => r.status),
      ['fulfilled', 'rejected'],
    );
    assert.ok(
      results[1].status === 'rejected' &&
        results[1].reason instanceof BrokerDeadLetterNotFoundError,
    );
    await broker.drain();
    assert.deepEqual(handled, ['billing:2']);
    // Never the oldest one instead.
    assert.equal((await broker.listDeadLetters(TOPIC)).items.length, 3);
  });

  test('[broker-t649] a send that fails leaves the letter for another try', async () => {
    const id = letterOf(await fail(1, 2), 'e-2', 'billing');
    const send = vi
      .spyOn(broker as unknown as { send: () => Promise<void> }, 'send')
      .mockRejectedValueOnce(new BrokerUnavailableError({ connection: 'main', op: 'publish' }));
    await assert.rejects(broker.replay(TOPIC, { id }), BrokerUnavailableError);
    send.mockRestore();
    assert.equal((await broker.listDeadLetters(TOPIC)).items.length, 4);
    assert.equal((await broker.replay(TOPIC, { id })).moved, 1);
    await broker.drain();
    assert.deepEqual(handled, ['billing:2']);
  });

  test('[broker-t650] the task takes --id and --group for one topic, and refuses what does not go with them', async () => {
    const letters = await fail(1, 2);
    const group = letters.find((l) => l.group?.endsWith('mails') === true)?.group ?? '';
    const write = vi.spyOn(process.stdout, 'write').mockImplementation(() => true);
    try {
      await brokerReplayTask.run([TOPIC, '--id', 'e-2', `--group=${group}`]);
    } finally {
      write.mockRestore();
    }
    await broker.drain();
    assert.deepEqual(handled, ['mails:2']);
    for (const args of [
      [TOPIC, '--group', group],
      [TOPIC, 'orders.order-paid', '--id', 'e-1'],
      [TOPIC, '--id', 'e-1', '--limit', '1'],
      [TOPIC, '--id'],
    ]) {
      assert.equal(
        await codeOf(brokerReplayTask.run(args)),
        'leyyo.broker.replay.invalid-argument',
      );
    }
    assert.equal(await codeOf(broker.replay(TOPIC, { group })), 'leyyo.broker.invalid-options');
    assert.equal(await codeOf(broker.replay(TOPIC, { id: '' })), 'leyyo.broker.invalid-options');
  });
});

describe('single dead letters', () => {
  test('[broker-t651] a list tells no data, key or header value, takes nothing, and goes on by its cursor', async () => {
    await fail(4711, 2, 3);
    const first = await broker.listDeadLetters(TOPIC, { limit: 4 });
    assert.equal(first.items.length, 4);
    assert.ok(first.cursor !== undefined);
    const second = await broker.listDeadLetters(TOPIC, { limit: 4, cursor: first.cursor });
    assert.equal(second.items.length, 2);
    assert.equal(second.cursor, undefined);
    const text = JSON.stringify([first, second]);
    assert.ok(!text.includes('customer-7') && !text.includes('4711,'));
    assert.deepEqual(Object.keys(first.items[0] ?? {}).sort(), [
      'attempts',
      'error',
      'eventId',
      'group',
      'id',
      'sizeBytes',
      'topic',
    ]);
    const group = first.items[0]?.group ?? '';
    assert.equal((await broker.listDeadLetters(TOPIC, { group })).items.length, 3);
    assert.equal((await broker.replay(TOPIC, { idleMs: 50 })).moved, 6);
    assert.deepEqual(await broker.listDeadLetters(TOPIC), { items: [] });
    assert.equal(
      await codeOf(broker.listDeadLetters(TOPIC, { limit: 101 })),
      'leyyo.broker.invalid-options',
    );
    assert.equal(
      await codeOf(broker.listDeadLetters(TOPIC, { cursor: 'x' })),
      'leyyo.broker.invalid-options',
    );
  });

  test('[broker-t652] a discarded letter is gone for good, and the others are replayed as before', async () => {
    const letters = await fail(1, 2);
    const id = letterOf(letters, 'e-1', 'mails');
    assert.equal((await broker.discardDeadLetter(TOPIC, { id })).eventId, 'e-1');
    await assert.rejects(broker.discardDeadLetter(TOPIC, { id }), BrokerDeadLetterNotFoundError);
    const left = (await broker.listDeadLetters(TOPIC)).items.map((l) => l.id);
    assert.deepEqual(
      left,
      letters.filter((l) => l.id !== id).map((l) => l.id),
    );
    assert.equal((await broker.replay(TOPIC, { idleMs: 50 })).moved, 3);
  });
});
