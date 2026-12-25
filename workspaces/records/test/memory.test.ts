import { afterEach, beforeAll, beforeEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { BadRequestError, config, logger } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { recordStores, type RecordStore } from '@leyyo/record';
import { MemoryRecordStore } from '@leyyo/record/testing';
import { brokerEventLedgers, brokers } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';
import { ledgerSuite } from '@leyyo/broker-testing';
import {
  BrokerInboxRecords,
  type RecordsEventLedger,
  type RecordsEventLedgerOptions,
} from '@leyyo/broker-records';
import { recordsLedgerOf } from './records-ledger.ts';

const TOPIC = 'orders.order-placed';
const GROUP = 'billing-service.invoices';

let count = 0;

/** A clock that moves only when told. */
function fakeClock(): { now: () => number; advance: (ms: number) => void } {
  let now = Date.now();
  return {
    now: () => now,
    advance: (ms) => {
      now += ms;
    },
  };
}

/** A connected memory record store of its own, on `clock` when given. */
async function memoryRecordStore(clock?: () => number): Promise<RecordStore> {
  count++;
  const setup = MemoryRecordStore.create(`inbox-${String(count)}`);
  const store = (clock === undefined ? setup : setup.clock(clock)).attach();
  await store.connect();
  return store;
}

/** A records ledger on a new memory record store. */
async function memoryLedger(
  options: Omit<RecordsEventLedgerOptions, 'store'> = {},
  clock?: () => number,
): Promise<RecordsEventLedger> {
  const store = await memoryRecordStore(clock);
  return recordsLedgerOf({ store: store.name, ...options });
}

beforeAll(() => {
  // The table prefix is read from the config; outside a lifecycle the tests load it.
  if (!config.isLoaded) {
    config.load({ sources: [testTool.source({})] });
  }
});

beforeEach(() => {
  recordStores.$testReset();
});

afterEach(() => {
  brokers.$testReset();
});

describe('on the memory record store', () => {
  // On the store's clock, faked, so holds and windows end without waiting.
  ledgerSuite("records on memory, the store's clock", async () => {
    const clock = fakeClock();
    return {
      ledger: await memoryLedger({ clockRefreshMs: 0 }, clock.now),
      advance: clock.advance,
    };
  });

  // On the process clock through the kept offset (the default of the record layer), waiting.
  ledgerSuite('records on memory, real clock', async () => ({ ledger: await memoryLedger() }));
});

describe('the records event ledger', () => {
  test('[broker-t511] keeps an event of a group as one record of broker.inbox: held with its claim, finished without', async () => {
    const clock = fakeClock();
    const ledger = await memoryLedger({ clockRefreshMs: 0 }, clock.now);
    assert.equal(ledger.name, `records:inbox-${String(count)}`);
    assert.equal(ledger.records.table, 'leyyo_broker_inbox');
    assert.equal(
      ledger.records.plan(),
      ['collection leyyo_broker_inbox', 'index ix_leyyo_broker_inbox_ttl (expiresAt)'].join(', '),
    );
    const key = ledger.keyOf(TOPIC, GROUP, 'e-1');
    assert.match(key, /^[0-9a-f]{64}$/);
    // A long name still fits a record key.
    assert.equal(ledger.keyOf(TOPIC, GROUP, 'e'.repeat(1000)).length, 64);
    const claim = await ledger.claim(TOPIC, GROUP, 'e-1', 1000);
    assert.ok(claim?.startsWith('held:'));
    assert.deepEqual((await ledger.records.collection.get(key))?.value, {
      topic: TOPIC,
      group: GROUP,
      eventId: 'e-1',
      claim,
      expiresAt: clock.now() + 1000,
    });
    await ledger.finish(TOPIC, GROUP, 'e-1', 5000);
    assert.deepEqual((await ledger.records.collection.get(key))?.value, {
      topic: TOPIC,
      group: GROUP,
      eventId: 'e-1',
      expiresAt: clock.now() + 5000,
    });
    const other = await ledger.claim(TOPIC, GROUP, 'e-2', 1000);
    assert.ok(other !== undefined);
    await ledger.release(TOPIC, GROUP, 'e-2', other);
    assert.equal(await ledger.records.collection.get(ledger.keyOf(TOPIC, GROUP, 'e-2')), undefined);
  });

  test('[broker-t635] an event finished in a transaction is kept with it or not at all, and only by the claim that holds it', async () => {
    const clock = fakeClock();
    const store = await memoryRecordStore(clock.now);
    const ledger = recordsLedgerOf({ store: store.name, clockRefreshMs: 0 });
    const finish = (claim: string, tx?: object): Promise<boolean> =>
      ledger.finishInTransaction(TOPIC, GROUP, 'e-1', claim, 60_000, tx);
    const first = await ledger.claim(TOPIC, GROUP, 'e-1', 1000);
    assert.ok(first !== undefined);
    // Without a transaction the event would be done before the work is.
    await assert.rejects(
      finish(first),
      testMatch.error({ code: 'leyyo.broker.records.no-transaction' }),
    );
    // Rolled back: the event is still held, not finished.
    await assert.rejects(
      store.transaction(async (tx) => {
        assert.equal(await finish(first, tx), true);
        throw new BadRequestError('Broken');
      }),
      BadRequestError,
    );
    assert.equal(await ledger.isFinished(TOPIC, GROUP, 'e-1'), false);
    // The delivery outran its claim and another one took the event: the late one is refused.
    clock.advance(1001);
    const second = await ledger.claim(TOPIC, GROUP, 'e-1', 1000);
    assert.ok(second !== undefined);
    assert.equal(await store.transaction((tx) => finish(first, tx)), false);
    assert.equal(await store.transaction((tx) => finish(second, tx)), true);
    assert.equal(await ledger.isFinished(TOPIC, GROUP, 'e-1'), true);
    // A retry after the commit is refused too.
    assert.equal(await store.transaction((tx) => finish(second, tx)), false);
  });

  test("[broker-t512] a hold and a window are measured by the store's clock, never by the process's", async () => {
    const clock = fakeClock();
    const ledger = await memoryLedger({ clockRefreshMs: 0 }, clock.now);
    assert.notEqual(await ledger.claim(TOPIC, GROUP, 'e-1', 20), undefined);
    // The process clock passes the hold; the store's has not moved.
    await testTool.settle(60);
    assert.equal(await ledger.claim(TOPIC, GROUP, 'e-1', 20), undefined);
    clock.advance(25);
    assert.notEqual(await ledger.claim(TOPIC, GROUP, 'e-1', 20), undefined);
  });

  test('[broker-t513] the ended events are removed by a claim, once per expireEveryMs at most, and by expire()', async () => {
    const clock = fakeClock();
    const ledger = await memoryLedger({ clockRefreshMs: 0, expireEveryMs: 80 }, clock.now);
    // Every record there is, the ended ones too (the store's own count, below the TTL).
    const rows = (): Promise<number> => ledger.records.collection.count();
    for (const id of ['e-1', 'e-2', 'e-3']) {
      await ledger.claim(TOPIC, GROUP, id, 10);
    }
    await ledger.finish(TOPIC, GROUP, 'e-3', 60_000);
    clock.advance(1000);
    // Ended, but nothing removed them yet: expireEveryMs has not passed since the ledger was made.
    await ledger.claim(TOPIC, GROUP, 'e-4', 60_000);
    assert.equal(await rows(), 4);
    await testTool.settle(120);
    await ledger.claim(TOPIC, GROUP, 'e-5', 60_000);
    await testTool.until(async () => (await rows()) === 3, { timeoutMs: 2000, intervalMs: 10 });
    // By hand, for a cron of the service: the one that ended since.
    await ledger.claim(TOPIC, GROUP, 'e-6', 10);
    clock.advance(20);
    assert.equal(await ledger.expire(), 1);
    assert.equal(await rows(), 3);
  });

  test('[broker-t514] a purge that fails is logged and never fails the claim', async () => {
    const clock = fakeClock();
    const ledger = await memoryLedger({ clockRefreshMs: 0, expireEveryMs: 1 }, clock.now);
    await ledger.open();
    ledger.records.expire = () => Promise.reject(new Error('store down'));
    const lines = logger.$testCapture();
    await testTool.settle(5);
    assert.notEqual(await ledger.claim(TOPIC, GROUP, 'e-1', 1000), undefined);
    await testTool.until(
      () => lines.some((l) => l.message === 'the ended events of the inbox could not be removed'),
      { timeoutMs: 2000, intervalMs: 10 },
    );
    assert.equal(await ledger.claim(TOPIC, GROUP, 'e-1', 1000), undefined);
  });

  test('[broker-t515] without its record store, or on one without a clock, every call is a developer error until the store is there', async () => {
    const missing = recordsLedgerOf({ store: 'inbox-later' });
    assert.equal(
      await testTool.rejectionCodeOf(missing.claim(TOPIC, GROUP, 'e-1', 1000)),
      'leyyo.record.store.not-found',
    );
    assert.equal(
      await testTool.rejectionCodeOf(missing.finish(TOPIC, GROUP, 'e-1', 1000)),
      'leyyo.record.store.not-found',
    );
    // A failed open is tried again: the store attached later is found.
    const late = MemoryRecordStore.create('inbox-later').attach();
    await late.connect();
    assert.notEqual(await missing.claim(TOPIC, GROUP, 'e-1', 1000), undefined);

    const store = await memoryRecordStore();
    // A store that gives no clock, as ClickHouse.
    Object.defineProperty(store, 'recordCapabilities', {
      get: () => ({ claimDue: 'fallback', expire: 'fallback', clock: 'none' }),
    });
    assert.equal(
      await testTool.rejectionCodeOf(recordsLedgerOf({ store: store.name }).open()),
      'leyyo.record.store.no-capability',
    );
    assert.throws(
      () => recordsLedgerOf({ store: store.name, expireEveryMs: 0 }),
      testMatch.error({ code: 'leyyo.broker.records.invalid-number' }),
    );
  });

  test('[broker-t516] BrokerInboxRecords is configured once before it attaches, to the broker of its name and a collection of its own', async () => {
    const store = await memoryRecordStore();
    assert.throws(
      () => BrokerInboxRecords.create('events').attach(),
      testMatch.error({ code: 'leyyo.broker.records.not-configured' }),
    );
    const setup = BrokerInboxRecords.create('events').configure({ store: store.name });
    assert.throws(
      () => setup.configure({ store: store.name }),
      testMatch.error({ code: 'leyyo.broker.records.configured' }),
    );
    const ledger = setup.attach();
    assert.equal(brokerEventLedgers.find('events'), ledger);
    assert.equal(brokerEventLedgers.find('main'), undefined);
    assert.throws(
      () => BrokerInboxRecords.create('events').configure({ store: store.name }).attach(),
      testMatch.error({ code: 'leyyo.broker.event-ledger-taken' }),
    );
    const own = BrokerInboxRecords.create()
      .configure({ store: store.name, collection: 'billing_inbox' })
      .attach();
    assert.equal(own.records.table, 'leyyo_broker_billing_inbox');
    assert.equal(brokerEventLedgers.find('main'), own);
  });

  test('[broker-t517] two brokers (pods) on one record store run an event once per group; a failed try gives its claim back', async () => {
    const store = await memoryRecordStore();
    const ledgerA = BrokerInboxRecords.create('pod-a').configure({ store: store.name }).attach();
    BrokerInboxRecords.create('pod-b').configure({ store: store.name }).attach();
    const first = BrokerMemory.create('pod-a').configure({}).attach();
    const second = BrokerMemory.create('pod-b').configure({}).attach();
    await first.connect();
    await second.connect();
    const state = { runs: 0, mails: 0, isDown: true };
    const subscriptions = [];
    for (const broker of [first, second]) {
      subscriptions.push(
        await broker.subscribe({
          topics: TOPIC,
          purpose: 'billing',
          mode: 'push',
          retries: 2,
          handler: () => {
            state.runs++;
            return state.isDown ? Promise.reject(new Error('down')) : Promise.resolve();
          },
        }),
      );
    }
    const mails = await second.subscribe({
      topics: TOPIC,
      purpose: 'mails',
      mode: 'push',
      handler: () => {
        state.mails++;
        return Promise.resolve();
      },
    });
    const [a, b] = subscriptions;
    assert.ok(a !== undefined && b !== undefined);
    const message = (deliveryCount: number) => [
      { value: '{}', headers: { 'event-id': 'e-1' }, deliveryCount },
    ];
    // The try fails: given back, its claim removed, so the other pod runs the next delivery.
    assert.equal((await a.deliver(TOPIC, message(1)))[0]?.isAcked, false);
    assert.equal(await ledgerA.records.count(), 0);
    state.isDown = false;
    assert.equal((await b.deliver(TOPIC, message(2)))[0]?.isAcked, true);
    assert.equal(state.runs, 2);
    // Settled: the copy either pod gets is acknowledged unrun; another group runs it once.
    assert.equal((await a.deliver(TOPIC, message(1)))[0]?.isAcked, true);
    assert.equal((await b.deliver(TOPIC, message(1)))[0]?.isAcked, true);
    assert.equal(state.runs, 2);
    assert.equal((await mails.deliver(TOPIC, message(1)))[0]?.isAcked, true);
    assert.equal((await mails.deliver(TOPIC, message(1)))[0]?.isAcked, true);
    assert.equal(state.mails, 1);
    assert.equal(await ledgerA.records.count(), 2);
    for (const subscription of [a, b, mails]) {
      await subscription.stop();
    }
    await first.close();
    await second.close();
  });
});
