import { afterEach, beforeEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testTool } from '@leyyo/core/testing';
import type { BrokerEventLedger } from '@leyyo/broker';

/** An event ledger for the suite, with how to move its clock and how to remove what it made. */
export interface LedgerSuiteTarget {
  readonly ledger: BrokerEventLedger;
  /**
   * Moves the clock the ledger measures its holds and windows by, in milliseconds; without it the
   * suite waits for the time to pass.
   */
  readonly advance?: (ms: number) => void | Promise<void>;
  /** Removes what the target made (a place of a server); called after every test. */
  readonly dispose?: () => Promise<void>;
}

/** Makes the ledger of one test: a new one, or one on a store whose earlier events may stay. */
export type LedgerSuiteFactory = () => Promise<LedgerSuiteTarget>;

/** The times of `ledgerSuite`. */
export interface LedgerSuiteOptions {
  /**
   * The hold and the window the suite lets pass, in milliseconds; 300 by default. A ledger that
   * rounds its times (the cache ledger keeps whole seconds) takes a multiple of its unit.
   */
  readonly passMs?: number;
  /**
   * How much longer than `passMs` the suite waits before it asks again, in milliseconds, without
   * `advance`; 150 by default.
   */
  readonly marginMs?: number;
}

/** A hold or a window that never ends within a test. */
const LONG_MS = 600_000;
const TOPIC = 'orders.order-placed';
const GROUP = 'billing-service.invoices';

/** The suites declared in this process, so the events of two of them never meet. */
let suiteCount = 0;

/**
 * The behaviour every event ledger (the inbox of a consumer, `BrokerEventLedger`) must have,
 * whatever keeps its events: `ledgerSuite('memory', async () => ({ ledger }))`. Every test asks
 * `create` for its ledger and takes event ids of its own (the process id, the time and a count),
 * so a ledger on a shared store needs no emptying between tests.
 */
export function ledgerSuite(
  name: string,
  create: LedgerSuiteFactory,
  options: LedgerSuiteOptions = {},
): void {
  const passMs = options.passMs ?? 300;
  const marginMs = options.marginMs ?? 150;
  const prefix = `e${String(process.pid)}x${String(Date.now())}n${String(++suiteCount)}`;
  let eventCount = 0;
  let target: LedgerSuiteTarget;
  let ledger: BrokerEventLedger;

  /** An event id no other test, suite or run takes. */
  const newEvent = (): string => `${prefix}-${String(++eventCount)}`;

  /** Lets `passMs` pass on the ledger's clock. */
  const pass = async (): Promise<void> => {
    if (target.advance === undefined) {
      await testTool.settle(passMs + marginMs);
      return;
    }
    await target.advance(passMs + 1);
  };

  describe(`the event ledger: ${name}`, () => {
    beforeEach(async () => {
      target = await create();
      ledger = target.ledger;
    });

    afterEach(async () => {
      await target.dispose?.();
    });

    test('[broker-t504] a claim answers a token of its own; a held event answers none', async () => {
      const event = newEvent();
      const other = newEvent();
      const first = await ledger.claim(TOPIC, GROUP, event, LONG_MS);
      assert.equal(typeof first, 'string');
      assert.notEqual(first, '');
      assert.equal(await ledger.claim(TOPIC, GROUP, event, LONG_MS), undefined);
      assert.equal(await ledger.claim(TOPIC, GROUP, event, LONG_MS), undefined);
      const second = await ledger.claim(TOPIC, GROUP, other, LONG_MS);
      assert.equal(typeof second, 'string');
      assert.notEqual(second, first);
    });

    test('[broker-t505] of many claims of one event at once only one gets the token, also after a hold ran out', async () => {
      const event = newEvent();
      const claimAll = (): Promise<(string | undefined)[]> =>
        Promise.all(Array.from({ length: 20 }, () => ledger.claim(TOPIC, GROUP, event, passMs)));
      const fresh = (await claimAll()).filter((c) => c !== undefined);
      assert.equal(fresh.length, 1);
      await pass();
      // The hold ran out: the claimers race for the place of the ended one.
      const again = (await claimAll()).filter((c) => c !== undefined);
      assert.equal(again.length, 1);
      assert.notEqual(again[0], fresh[0]);
    });

    test('[broker-t506] a claim holds the event until holdMs passed, then the next claim takes it', async () => {
      const event = newEvent();
      const kept = newEvent();
      const first = await ledger.claim(TOPIC, GROUP, event, passMs);
      assert.notEqual(first, undefined);
      assert.notEqual(await ledger.claim(TOPIC, GROUP, kept, LONG_MS), undefined);
      await pass();
      const second = await ledger.claim(TOPIC, GROUP, event, LONG_MS);
      assert.notEqual(second, undefined);
      assert.notEqual(second, first);
      // A longer hold of the same time is still there.
      assert.equal(await ledger.claim(TOPIC, GROUP, kept, LONG_MS), undefined);
    });

    test('[broker-t507] a release frees its own claim only: a late one leaves the claim another delivery took', async () => {
      const event = newEvent();
      const first = await ledger.claim(TOPIC, GROUP, event, passMs);
      assert.ok(first !== undefined);
      await pass();
      const second = await ledger.claim(TOPIC, GROUP, event, LONG_MS);
      assert.ok(second !== undefined);
      // The first delivery outran its hold and gives up late: the second's claim stays.
      await ledger.release(TOPIC, GROUP, event, first);
      assert.equal(await ledger.claim(TOPIC, GROUP, event, LONG_MS), undefined);
      // A token nobody got frees nothing either.
      await ledger.release(TOPIC, GROUP, event, `${second}x`);
      assert.equal(await ledger.claim(TOPIC, GROUP, event, LONG_MS), undefined);
      await ledger.release(TOPIC, GROUP, event, second);
      const third = await ledger.claim(TOPIC, GROUP, event, LONG_MS);
      assert.ok(third !== undefined);
      // Released twice, and an event never claimed: nothing happens, nothing fails.
      await ledger.release(TOPIC, GROUP, event, second);
      assert.equal(await ledger.claim(TOPIC, GROUP, event, LONG_MS), undefined);
      await ledger.release(TOPIC, GROUP, newEvent(), second);
    });

    test('[broker-t508] a finished event answers no claim until windowMs passed, whatever its hold was', async () => {
      const event = newEvent();
      const kept = newEvent();
      const claim = await ledger.claim(TOPIC, GROUP, event, LONG_MS);
      assert.ok(claim !== undefined);
      await ledger.finish(TOPIC, GROUP, event, passMs);
      assert.equal(await ledger.claim(TOPIC, GROUP, event, LONG_MS), undefined);
      // A short hold, a long window: the window counts.
      assert.notEqual(await ledger.claim(TOPIC, GROUP, kept, passMs), undefined);
      await ledger.finish(TOPIC, GROUP, kept, LONG_MS);
      await pass();
      // The window replaced the hold: it ended, so a late copy runs again.
      assert.notEqual(await ledger.claim(TOPIC, GROUP, event, LONG_MS), undefined);
      assert.equal(await ledger.claim(TOPIC, GROUP, kept, LONG_MS), undefined);
    });

    test('[broker-t509] a finished event is never freed by the claim that ran it; one finished unclaimed is kept too', async () => {
      const event = newEvent();
      const unclaimed = newEvent();
      const claim = await ledger.claim(TOPIC, GROUP, event, LONG_MS);
      assert.ok(claim !== undefined);
      await ledger.finish(TOPIC, GROUP, event, LONG_MS);
      await ledger.release(TOPIC, GROUP, event, claim);
      assert.equal(await ledger.claim(TOPIC, GROUP, event, LONG_MS), undefined);
      await ledger.finish(TOPIC, GROUP, unclaimed, LONG_MS);
      assert.equal(await ledger.claim(TOPIC, GROUP, unclaimed, LONG_MS), undefined);
      // Finished again: the newer window counts.
      await ledger.finish(TOPIC, GROUP, unclaimed, passMs);
      await pass();
      assert.notEqual(await ledger.claim(TOPIC, GROUP, unclaimed, LONG_MS), undefined);
    });

    test('[broker-t510] an event is held and finished per topic and group: another topic, group or event is free', async () => {
      const event = newEvent();
      const claim = await ledger.claim(TOPIC, GROUP, event, LONG_MS);
      assert.ok(claim !== undefined);
      const otherTopic = await ledger.claim('orders.order-paid', GROUP, event, LONG_MS);
      const otherGroup = await ledger.claim(TOPIC, 'mail-service.receipts', event, LONG_MS);
      assert.ok(otherTopic !== undefined);
      assert.ok(otherGroup !== undefined);
      assert.equal(new Set([claim, otherTopic, otherGroup]).size, 3);
      // A release and a finish reach only their own topic and group.
      await ledger.release('orders.order-paid', GROUP, event, claim);
      await ledger.release(TOPIC, 'mail-service.receipts', event, claim);
      assert.equal(await ledger.claim(TOPIC, GROUP, event, LONG_MS), undefined);
      await ledger.finish('orders.order-paid', GROUP, event, LONG_MS);
      await ledger.release(TOPIC, 'mail-service.receipts', event, otherGroup);
      assert.equal(await ledger.claim('orders.order-paid', GROUP, event, LONG_MS), undefined);
      assert.notEqual(
        await ledger.claim(TOPIC, 'mail-service.receipts', event, LONG_MS),
        undefined,
      );
      // Names that only differ in where they are cut are different events.
      const cut = newEvent();
      assert.notEqual(await ledger.claim('orders.a', `b.${cut}`, 'c', LONG_MS), undefined);
      assert.notEqual(await ledger.claim('orders.a', 'b', `${cut}.c`, LONG_MS), undefined);
    });

    test('[broker-t597] only a finished event within its window says so: a held, released, ended or unknown one does not', async () => {
      const event = newEvent();
      const isFinished = (): Promise<boolean> => ledger.isFinished(TOPIC, GROUP, event);
      assert.equal(await isFinished(), false);
      const claim = await ledger.claim(TOPIC, GROUP, event, LONG_MS);
      assert.ok(claim !== undefined);
      // Held: its holder may die, so a copy of the message must not be dropped.
      assert.equal(await isFinished(), false);
      await ledger.release(TOPIC, GROUP, event, claim);
      assert.equal(await isFinished(), false);
      await ledger.finish(TOPIC, GROUP, event, passMs);
      assert.equal(await isFinished(), true);
      assert.equal(await ledger.isFinished('orders.order-paid', GROUP, event), false);
      assert.equal(await ledger.isFinished(TOPIC, 'mail-service.receipts', event), false);
      await pass();
      assert.equal(await isFinished(), false);
    });
  });
}
