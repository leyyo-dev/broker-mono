import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { logger, systemInfo } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { cache } from '@leyyo/cache';
import { CacheMemory } from '@leyyo/cache/testing';
import {
  brokerEvent,
  BrokerEventHeldError,
  brokerEventLedgers,
  brokers,
  type BrokerEventLedger,
} from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';

// Tests of internal modules (`../src/...`) run on the sources only; see CONTRIBUTING.md.
const IS_DIST = process.env['LEYYO_TEST_MODE'] === 'dist';

let ledgerCount = 0;

/** A memory ledger of its own, made by the public API under a broker name no test uses. */
function memoryLedger(): BrokerEventLedger {
  ledgerCount++;
  return brokerEventLedgers.attachMemory(`ledger-${String(ledgerCount)}`);
}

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
      lines.filter((l) => l.message === 'a message whose event was settled is dropped').length,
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
    assert.notEqual(await lateRelease(memoryLedger(), 5), undefined);
  });

  test.skipIf(IS_DIST)(
    '[broker-t459] the cache ledger: a late release never frees the claim another pod took',
    async () => {
      const events = CacheMemory.create('events').configure({}).attach();
      await events.connect();
      const { createCacheEventLedger } = await import('../src/event-ledger.ts');
      const ledger = await createCacheEventLedger('main', 'events', 'memory');
      assert.notEqual(await lateRelease(ledger, 1000), undefined);
      await events.close();
    },
  );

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

/** A pushed listener of `TOPIC` that counts its runs; `work` is what a run does. */
async function pushed(
  broker: BrokerMemory,
  work: (run: number) => Promise<void> = () => Promise.resolve(),
  options: { retries?: number; retryDelayMs?: number } = {},
) {
  const state = { runs: 0 };
  const subscription = await broker.subscribe({
    topics: TOPIC,
    purpose: 'billing',
    mode: 'push',
    ...options,
    handler: () => {
      state.runs++;
      return work(state.runs);
    },
  });
  const deliver = (headers: Record<string, string>, deliveryCount = 1) =>
    subscription.deliver(TOPIC, [{ value: '{}', headers, deliveryCount }]);
  return { state, subscription, deliver };
}

describe('the inbox of a consumer (broker-433)', () => {
  test('[broker-t493] a second copy within the window is acknowledged without a run and counted as a duplicate', async () => {
    const infra = testTool.infra();
    const broker = BrokerMemory.create().configure({}).attach();
    await broker.connect();
    const { state, subscription, deliver } = await pushed(broker);
    const first = await deliver({ 'event-id': 'e-1' });
    const second = await deliver({ 'event-id': 'e-1' }, 2);
    assert.equal(first[0]?.isAcked, true);
    assert.equal(second[0]?.isAcked, true);
    assert.equal(state.runs, 1);
    assert.equal(infra.metrics.get('broker_messages_consumed_total')?.calls.length, 1);
    assert.equal(infra.metrics.get('broker_messages_duplicate_total')?.calls.length, 1);
    await subscription.stop();
    await broker.close();
  });

  test('[broker-t494] a failed handler gives its claim up and never finishes the event, so its next delivery runs', async () => {
    const memory = memoryLedger();
    const calls: string[] = [];
    brokerEventLedgers.attach('main', {
      claim: (topic, group, eventId, holdMs) => {
        calls.push('claim');
        return memory.claim(topic, group, eventId, holdMs);
      },
      isFinished: (topic, group, eventId) => memory.isFinished(topic, group, eventId),
      finish: (topic, group, eventId, windowMs) => {
        calls.push('finish');
        return memory.finish(topic, group, eventId, windowMs);
      },
      release: (topic, group, eventId, claim) => {
        calls.push('release');
        return memory.release(topic, group, eventId, claim);
      },
    });
    const broker = BrokerMemory.create().configure({}).attach();
    await broker.connect();
    const { state, subscription, deliver } = await pushed(
      broker,
      (run) => (run === 1 ? Promise.reject(new Error('down')) : Promise.resolve()),
      { retries: 2 },
    );
    assert.equal((await deliver({ 'event-id': 'e-fail' }))[0]?.isAcked, false);
    assert.deepEqual(calls, ['claim', 'release']);
    assert.equal((await deliver({ 'event-id': 'e-fail' }, 2))[0]?.isAcked, true);
    assert.equal(state.runs, 2);
    assert.deepEqual(calls, ['claim', 'release', 'claim', 'finish']);
    await subscription.stop();
    await broker.close();
  });

  test('[broker-t495] of two pushed copies at once one runs; the other is given back with a delay and acknowledged once the first settled', async () => {
    const broker = BrokerMemory.create().configure({}).attach();
    await broker.connect();
    const { state, subscription, deliver } = await pushed(broker, () => wait(50));
    const outcomes = await Promise.all([
      deliver({ 'event-id': 'e-twice' }),
      deliver({ 'event-id': 'e-twice' }),
    ]);
    assert.equal(state.runs, 1);
    assert.deepEqual(
      outcomes.map((o) => o[0]?.isAcked),
      [true, false],
    );
    const held = outcomes[1][0];
    assert.ok(held !== undefined && !held.isAcked);
    assert.ok(held.error instanceof BrokerEventHeldError);
    // The longest the other delivery may hold the event, so one more delivery is enough.
    assert.ok((held.retryDelayMs ?? 0) >= 60_000);
    assert.equal((await deliver({ 'event-id': 'e-twice' }, 2))[0]?.isAcked, true);
    assert.equal(state.runs, 1);
    await subscription.stop();
    await broker.close();
  });

  test('[broker-t632] a handler finishes its event in its own transaction; a delivery that no longer holds it is given back, then dropped', async () => {
    const memory = memoryLedger();
    const joined: unknown[] = [];
    const finished = new Set<string>();
    brokerEventLedgers.attach('main', {
      claim: (topic, group, eventId, holdMs) => memory.claim(topic, group, eventId, holdMs),
      isFinished: (topic, group, eventId) => memory.isFinished(topic, group, eventId),
      finish: (topic, group, eventId, windowMs) => memory.finish(topic, group, eventId, windowMs),
      release: (topic, group, eventId, claim) => memory.release(topic, group, eventId, claim),
      finishInTransaction: async (topic, group, eventId, claim, windowMs, tx) => {
        joined.push({ topic, eventId, isHeld: claim.startsWith('held:'), tx });
        if (finished.has(eventId)) {
          return false;
        }
        finished.add(eventId);
        await memory.finish(topic, group, eventId, windowMs);
        return true;
      },
    });
    const broker = BrokerMemory.create().configure({}).attach();
    await broker.connect();
    const tx = { id: 'tx-1' };
    const answers: unknown[] = [];
    const { state, subscription, deliver } = await pushed(broker, async (run) => {
      answers.push(await brokerEvent.finishInTransaction(tx).catch((e: unknown) => e));
      if (run === 1) {
        // The transaction is committed, and the handler fails after it.
        throw new Error('down');
      }
    });
    assert.equal((await deliver({ 'event-id': 'e-tx' }))[0]?.isAcked, false);
    assert.deepEqual(joined, [{ topic: TOPIC, eventId: 'e-tx', isHeld: true, tx }]);
    // The next delivery finds the event finished: acknowledged, no second run.
    assert.equal((await deliver({ 'event-id': 'e-tx' }, 2))[0]?.isAcked, true);
    assert.equal(state.runs, 1);
    // A message without an event has nothing to keep.
    assert.equal((await deliver({}))[0]?.isAcked, true);
    assert.deepEqual(answers, [true, false]);
    await subscription.stop();
    await broker.close();
  });

  test('[broker-t633] a refused finish fails the try with BrokerEventHeldError; a ledger without transactions and a call outside a handler are developer errors', async () => {
    await assert.rejects(
      brokerEvent.finishInTransaction(),
      testMatch.error({ code: 'leyyo.broker.event.no-delivery' }),
    );
    const memory = memoryLedger();
    brokerEventLedgers.attach('refusing', {
      claim: (topic, group, eventId, holdMs) => memory.claim(topic, group, eventId, holdMs),
      isFinished: (topic, group, eventId) => memory.isFinished(topic, group, eventId),
      finish: (topic, group, eventId, windowMs) => memory.finish(topic, group, eventId, windowMs),
      release: (topic, group, eventId, claim) => memory.release(topic, group, eventId, claim),
      finishInTransaction: () => Promise.resolve(false),
    });
    const errors: unknown[] = [];
    for (const name of ['refusing', 'main']) {
      const broker = BrokerMemory.create(name).configure({}).attach();
      await broker.connect();
      const { subscription, deliver } = await pushed(broker, async () => {
        try {
          await brokerEvent.finishInTransaction();
        } catch (e) {
          errors.push(e);
          throw e;
        }
      });
      assert.equal((await deliver({ 'event-id': 'e-no' }))[0]?.isAcked, false);
      await subscription.stop();
      await broker.close();
    }
    assert.ok(errors[0] instanceof BrokerEventHeldError);
    testMatch.error({ code: 'leyyo.broker.event.ledger-not-transactional' })(errors[1]);
  });

  test('[broker-t496] messages without an event-id are never taken for copies, also side by side', async () => {
    const broker = BrokerMemory.create().configure({}).attach();
    await broker.connect();
    const { state, subscription, deliver } = await pushed(broker, () => wait(20));
    await Promise.all([deliver({}), deliver({}), deliver({ 'event-id': '' })]);
    await deliver({});
    assert.equal(state.runs, 4);
    await subscription.stop();
    await broker.close();
  });

  test('[broker-t497] past eventWindowMs the event is forgotten, so a late copy runs again', async () => {
    const broker = BrokerMemory.create().configure({ eventWindowMs: 60 }).attach();
    await broker.connect();
    const { state, subscription, deliver } = await pushed(broker);
    await deliver({ 'event-id': 'e-late' });
    await deliver({ 'event-id': 'e-late' });
    assert.equal(state.runs, 1);
    await wait(120);
    assert.equal((await deliver({ 'event-id': 'e-late' }))[0]?.isAcked, true);
    assert.equal(state.runs, 2);
    await subscription.stop();
    await broker.close();
  });

  test('[broker-t498] an attached ledger is the inbox of its broker: shared by two brokers, before a named cache, one per broker', async () => {
    const shared = brokerEventLedgers.attachMemory('pod-a');
    brokerEventLedgers.attach('pod-b', shared);
    assert.deepEqual(brokerEventLedgers.names(), ['pod-a', 'pod-b']);
    assert.equal(brokerEventLedgers.find('main'), undefined);
    assert.equal(
      testTool.codeOf(() => brokerEventLedgers.attachMemory('pod-a')),
      'leyyo.broker.event-ledger-taken',
    );
    // The cache `missing` is never asked: the attached ledger wins.
    const first = BrokerMemory.create('pod-a').configure({ eventLedger: 'missing' }).attach();
    const second = BrokerMemory.create('pod-b').configure({}).attach();
    await first.connect();
    await second.connect();
    const a = await pushed(first);
    const b = await pushed(second);
    assert.equal((await a.deliver({ 'event-id': 'e-1' }))[0]?.isAcked, true);
    assert.equal((await b.deliver({ 'event-id': 'e-1' }))[0]?.isAcked, true);
    assert.equal(a.state.runs + b.state.runs, 1);
    await a.subscription.stop();
    await b.subscription.stop();
    await first.close();
    await second.close();
    brokers.$testReset();
    assert.deepEqual(brokerEventLedgers.names(), []);
  });

  test('[broker-t499] a ledger that cannot be asked gives the message back unrun; one that cannot keep a settled event leaves it settled', async () => {
    const memory = memoryLedger();
    const state = { claimFails: true, finishFails: true };
    brokerEventLedgers.attach('main', {
      claim: (topic, group, eventId, holdMs) =>
        state.claimFails
          ? Promise.reject(new Error('store down'))
          : memory.claim(topic, group, eventId, holdMs),
      isFinished: (topic, group, eventId) => memory.isFinished(topic, group, eventId),
      finish: (topic, group, eventId, windowMs) =>
        state.finishFails
          ? Promise.reject(new Error('store down'))
          : memory.finish(topic, group, eventId, windowMs),
      release: (topic, group, eventId, claim) => memory.release(topic, group, eventId, claim),
    });
    const broker = BrokerMemory.create().configure({}).attach();
    await broker.connect();
    const lines = logger.$testCapture();
    const { state: handler, subscription, deliver } = await pushed(broker);
    const refused = await deliver({ 'event-id': 'e-1' });
    assert.equal(refused[0]?.isAcked, false);
    assert.equal(handler.runs, 0);
    state.claimFails = false;
    assert.equal((await deliver({ 'event-id': 'e-1' }, 2))[0]?.isAcked, true);
    assert.equal(handler.runs, 1);
    assert.equal(
      lines.filter(
        (l) =>
          l.message === 'the event of a settled message could not be kept; a second copy may run',
      ).length,
      1,
    );
    await subscription.stop();
    await broker.close();
  });
});

describe('a replay of an event the ledger settled', () => {
  test('[broker-t592] the group that gave the event up runs the replayed letter; a group that handled it does not', async () => {
    const broker = BrokerMemory.create().configure({}).attach();
    await broker.connect();
    let isBroken = true;
    const billing: string[] = [];
    let mails = 0;
    await broker.subscribe({
      topics: TOPIC,
      purpose: 'billing',
      retries: 0,
      handler: (m) => {
        if (isBroken) {
          return Promise.reject(new Error('down'));
        }
        billing.push(m.headers['event-id'] ?? '');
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
    await broker.publish(TOPIC, relayed('e-1'));
    await broker.drain();
    assert.equal(broker.native.get(`${TOPIC}.dlq`)?.length, 1);
    // Still broken: the replayed letter goes back to the dead letters, never lost.
    assert.equal((await broker.replay(TOPIC, { idleMs: 50 })).moved, 1);
    await broker.drain();
    isBroken = false;
    assert.equal((await broker.replay(TOPIC, { idleMs: 50 })).moved, 1);
    await broker.drain();
    assert.deepEqual(billing, ['e-1']);
    assert.equal(mails, 1);
    // A late copy of the event itself is still a copy.
    await broker.publish(TOPIC, relayed('e-1'));
    await broker.drain();
    assert.deepEqual(billing, ['e-1']);
    await broker.close();
  });

  test('[broker-t593] a letter a replay sent twice runs once', async () => {
    const broker = BrokerMemory.create().configure({}).attach();
    await broker.connect();
    let isBroken = true;
    let runs = 0;
    await broker.subscribe({
      topics: TOPIC,
      purpose: 'billing',
      retries: 0,
      handler: () => {
        if (isBroken) {
          return Promise.reject(new Error('down'));
        }
        runs++;
        return Promise.resolve();
      },
    });
    await broker.publish(TOPIC, relayed('e-1'));
    await broker.drain();
    // A stop between the send and the end of the letter leaves it there: the next replay sends it
    // again.
    const letters = broker.native.get(`${TOPIC}.dlq`) ?? [];
    const letter = letters[0];
    assert.ok(letter !== undefined);
    letters.push({ ...letter });
    isBroken = false;
    assert.equal((await broker.replay(TOPIC, { idleMs: 50 })).moved, 2);
    await broker.drain();
    assert.equal(runs, 1);
    await broker.close();
  });
});

describe('a pulled message whose event another pod holds', () => {
  const GROUP = `${systemInfo.serviceName ?? 'service'}.invoices`;

  /** A pulled listener whose ledger is shared with a pod that holds the event `e-held`. */
  async function held(holdMs: number) {
    const ledger = memoryLedger();
    brokerEventLedgers.attach('main', ledger);
    const broker = BrokerMemory.create().configure({}).attach();
    await broker.connect();
    const state = { runs: 0 };
    const subscription = await broker.subscribe({
      topics: TOPIC,
      purpose: 'invoices',
      // One try only: a wait that was given back would send it to the dead letters unrun.
      retries: 0,
      handler: () => {
        state.runs++;
        return Promise.resolve();
      },
    });
    const claim = await ledger.claim(TOPIC, GROUP, 'e-held', holdMs);
    assert.ok(claim !== undefined);
    await broker.publish(TOPIC, relayed('e-held'));
    return { ledger, broker, state, subscription };
  }

  test('[broker-t594] it waits and runs once the claim of a dead pod ran out, in the same delivery, never in the dead letters', async () => {
    const { ledger, broker, state } = await held(300);
    await wait(50);
    assert.equal(state.runs, 0);
    await broker.drain();
    assert.equal(state.runs, 1);
    assert.equal(await ledger.isFinished(TOPIC, GROUP, 'e-held'), true);
    assert.equal(broker.native.get(`${TOPIC}.dlq`)?.length ?? 0, 0);
    await broker.close();
  });

  test('[broker-t595] it is dropped without a run once the other pod finished the event', async () => {
    const lines = logger.$testCapture();
    const dropped = (): number =>
      lines.filter((l) => l.message === 'a message whose event was settled is dropped').length;
    const { ledger, broker, state } = await held(600_000);
    await wait(50);
    assert.equal(dropped(), 0);
    await ledger.finish(TOPIC, GROUP, 'e-held', 600_000);
    await broker.drain();
    assert.equal(state.runs, 0);
    assert.equal(dropped(), 1);
    await broker.close();
  });

  test('[broker-t596] a stop ends the wait at once and leaves the message for its next delivery', async () => {
    const { ledger, broker, state, subscription } = await held(600_000);
    await wait(50);
    const startedAt = performance.now();
    await subscription.stop();
    await broker.drain();
    assert.ok(performance.now() - startedAt < 5_000);
    assert.equal(state.runs, 0);
    // Neither finished nor claimed by the stopped consumer: the other pod still holds it.
    assert.equal(await ledger.isFinished(TOPIC, GROUP, 'e-held'), false);
    await broker.close();
  });
});
