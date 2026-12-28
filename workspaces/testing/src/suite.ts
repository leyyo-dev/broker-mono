import { afterAll, beforeAll, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  asl,
  callDeadline,
  DeveloperError,
  messaging,
  messagingHookTool,
  sourceHooks,
  type MessagingEndpoint,
} from '@leyyo/core';
import {
  brokerHookReplier,
  brokerHookTransport,
  brokerPayloadChecks,
  BrokerUnavailableError,
  type BrokerBase,
  type BrokerMessage,
  type SubscribeOptions,
  type Subscription,
} from '@leyyo/broker';

/** A connected broker for the suite, with how to remove its topics afterwards. */
export interface BrokerSuiteTarget {
  readonly broker: BrokerBase;
  readonly dispose?: (topics: readonly string[], groups: readonly string[]) => Promise<void>;
  /** The driver reads the lag of its consumers (`WireConsumer.lag`): the suite then requires it. */
  readonly readsLag?: boolean;
}

/** The suites set up in this process, so two set up in one millisecond still differ. */
let suiteCount = 0;

/**
 * Opens a broker; `prefix` is `t<pid>x<ms>n<count>` (the count of suites in this process), so
 * suites of other processes, of other test runs or set up in the same millisecond get topics of
 * their own.
 */
export type BrokerSuiteFactory = (prefix: string) => Promise<BrokerSuiteTarget>;

/** Waits until the check passes or the time is up. */

/**
 * The behaviour every broker driver must have:
 * `brokerSuite(2, async (prefix) => ({ broker: ..., dispose: ... }), 30_000)`. The suite closes the
 * broker at the end, after `dispose`.
 */
export function brokerSuite(_file: number, create: BrokerSuiteFactory, waitMs = 5000): void {
  const prefix = `t${String(process.pid)}x${String(Date.now())}n${String(++suiteCount)}`;
  const topic = (name: string): string => `${prefix}.${name}`;
  const used: string[] = [];
  const groups: string[] = [];
  const purpose = (name: string): string => `${prefix}-${name}`;
  let target: BrokerSuiteTarget | undefined;
  let broker: BrokerBase;

  beforeAll(async () => {
    target = await create(prefix);
    broker = target.broker;
    // Every group the suite creates is removed at the end.
    const subscribe = broker.subscribe.bind(broker);
    broker.subscribe = async <D>(options: SubscribeOptions<D>): Promise<Subscription> => {
      const subscription = await subscribe(options);
      groups.push(subscription.group);
      return subscription;
    };
  });

  afterAll(async () => {
    if (target === undefined) {
      return;
    }
    await broker.close();
    await target.dispose?.(
      used.flatMap((t) => [t, `${t}.dlq`]),
      groups,
    );
  });

  describe(`publish and consume`, () => {
    test('[broker-t426] a message remains available after a prepared consumer fails activation', async () => {
      const name = topic('activation');
      used.push(name);
      const rejected = Promise.withResolvers<boolean>();
      const approved = Promise.withResolvers<boolean>();
      const handled: number[] = [];
      const subscribe = (activationOutcome: Promise<boolean>) =>
        broker.subscribe<number>({
          topics: name,
          purpose: purpose('activation'),
          fromBeginning: true,
          activationOutcome,
          handler: (message) => {
            handled.push(message.data);
            return Promise.resolve();
          },
        });
      const first = await subscribe(rejected.promise);
      try {
        await broker.publish(name, { data: 1 });
        await testTool.settle(100);
        assert.deepEqual(handled, []);
      } finally {
        rejected.resolve(false);
        await first.stop();
      }
      const second = await subscribe(approved.promise);
      try {
        approved.resolve(true);
        await testTool.until(() => handled.length === 1, { timeoutMs: waitMs, intervalMs: 50 });
        assert.deepEqual(handled, [1]);
      } finally {
        await second.stop();
      }
    });

    test(`[broker-t81] delivers the data, key, version and correlation id`, async () => {
      const name = topic('order-created');
      used.push(name);
      const got: BrokerMessage<{ orderId: number }>[] = [];
      const correlations: (string | undefined)[] = [];
      const sub = await broker.subscribe<{ orderId: number }>({
        topics: name,
        purpose: purpose('roundtrip'),
        fromBeginning: true,
        handler: (m) => {
          got.push(m);
          correlations.push(asl.correlationId);
          return Promise.resolve();
        },
      });
      await asl.run(
        'test',
        () => broker.publish(name, { key: 'o1', data: { orderId: 1 }, dataVersion: 2 }),
        {
          correlationId: 'corr-1',
        },
      );
      await testTool.until(() => got.length === 1, { timeoutMs: waitMs, intervalMs: 50 });
      testMatch.like(got[0], {
        topic: name,
        key: 'o1',
        data: { orderId: 1 },
        dataVersion: 2,
      });
      assert.equal(got[0]?.headers['correlation-id'], 'corr-1');
      testMatch.same(correlations, ['corr-1']);
      assert.equal(sub.group.endsWith(`.${prefix}-roundtrip`), true);
      await sub.stop();
    });

    test(`[broker-t82] every group gets every message`, async () => {
      const name = topic('order-paid');
      used.push(name);
      const a: number[] = [];
      const b: number[] = [];
      const subA = await broker.subscribe<number>({
        topics: name,
        purpose: purpose('group-a'),
        fromBeginning: true,
        handler: (m) => {
          a.push(m.data);
          return Promise.resolve();
        },
      });
      const subB = await broker.subscribe<number>({
        topics: name,
        purpose: purpose('group-b'),
        fromBeginning: true,
        handler: (m) => {
          b.push(m.data);
          return Promise.resolve();
        },
      });
      await broker.publishMany(name, [{ data: 1 }, { data: 2 }, { data: 3 }]);
      await testTool.until(() => a.length === 3 && b.length === 3, {
        timeoutMs: waitMs,
        intervalMs: 50,
      });
      testMatch.same(a, [1, 2, 3]);
      testMatch.same(b, [1, 2, 3]);
      await subA.stop();
      await subB.stop();
    });

    test(`[broker-t83] writes the messaging fields of every attempt`, async () => {
      const name = topic('order-shipped');
      used.push(name);
      const seen: Record<string, string | number | undefined>[] = [];
      const sub = await broker.subscribe({
        topics: name,
        purpose: purpose('fields'),
        fromBeginning: true,
        retries: 1,
        retryDelayMs: 0,
        handler: () => {
          const { system, destination, group, attempt } = messaging;
          seen.push({ system, destination, group, attempt });
          return seen.length === 1
            ? Promise.reject(new Error('first try fails'))
            : Promise.resolve();
        },
      });
      await broker.publish(name, { data: 1 });
      await testTool.until(() => seen.length === 2, { timeoutMs: waitMs, intervalMs: 50 });
      const fields = { system: broker.tech, destination: name, group: sub.group };
      testMatch.same(seen, [
        { ...fields, attempt: 1 },
        { ...fields, attempt: 2 },
      ]);
      await sub.stop();
    });
  });

  describe(`consumers of the pod`, () => {
    test(`[broker-t300] a consumer is listed running, with the message in hand and its lag where the driver reads it`, async () => {
      const name = topic('order-held');
      used.push(name);
      let release: () => void = () => undefined;
      const held = new Promise<void>((resolve) => {
        release = resolve;
      });
      let begun = 0;
      const sub = await broker.subscribe<number>({
        topics: name,
        purpose: purpose('held'),
        fromBeginning: true,
        handler: async () => {
          begun++;
          await held;
        },
      });
      try {
        for (let i = 0; i < 4; i++) {
          await broker.publish(name, { data: i });
        }
        await testTool.until(() => begun === 1, { timeoutMs: waitMs, intervalMs: 50 });
        const [state, ...others] = (await broker.consumers()).filter((c) => c.group === sub.group);
        assert.equal(others.length, 0);
        testMatch.like(state, { topics: [name], status: 'running', handling: 1 });
        // The three behind the one in hand wait at least; a driver that cannot read it leaves it out.
        assert.ok(
          state?.lag === undefined ? target?.readsLag !== true : state.lag >= 3,
          `lag ${String(state?.lag)}`,
        );
      } finally {
        release();
        await sub.stop();
      }
      assert.equal((await broker.consumers()).filter((c) => c.group === sub.group).length, 0);
    });
  });

  describe(`failures`, () => {
    test(`[broker-t84] tries a failed message again`, async () => {
      const name = topic('retry-once');
      used.push(name);
      let calls = 0;
      const sub = await broker.subscribe<number>({
        topics: name,
        purpose: purpose('retrying'),
        fromBeginning: true,
        retries: 3,
        retryDelayMs: 10,
        handler: () => {
          calls++;
          return calls < 3 ? Promise.reject(new Error('not yet')) : Promise.resolve();
        },
      });
      await broker.publish(name, { data: 1 });
      await testTool.until(() => calls === 3, { timeoutMs: waitMs, intervalMs: 50 });
      await sub.stop();
    });

    test(`[broker-t85] moves a message to the dead letters after its tries`, async () => {
      const name = topic('always-fails');
      used.push(name);
      const dead: BrokerMessage[] = [];
      const deadSub = await broker.subscribe({
        topics: `${name}.dlq`,
        purpose: purpose('dead-letters'),
        fromBeginning: true,
        handler: (m) => {
          dead.push(m);
          return Promise.resolve();
        },
      });
      const sub = await broker.subscribe({
        topics: name,
        purpose: purpose('failing'),
        fromBeginning: true,
        retries: 1,
        retryDelayMs: 10,
        handler: () => Promise.reject(new Error('broken')),
      });
      await broker.publish(name, { key: 'k', data: { a: 1 } });
      await testTool.until(() => dead.length === 1, { timeoutMs: waitMs, intervalMs: 50 });
      testMatch.like(dead[0], { key: 'k', data: { a: 1 } });
      testMatch.like(dead[0]?.headers, {
        'dlq-error': 'Error',
        'dlq-attempts': '2',
        'dlq-topic': name,
      });
      await sub.stop();
      await deadSub.stop();
    });

    test(`[broker-t86] replays the dead letters to their topic, without the dlq headers`, async () => {
      const name = topic('replayed');
      used.push(name);
      let isBroken = true;
      let failures = 0;
      const handled: BrokerMessage[] = [];
      const sub = await broker.subscribe({
        topics: name,
        purpose: purpose('replayed'),
        fromBeginning: true,
        retries: 0,
        handler: (m) => {
          if (isBroken) {
            failures++;
            return Promise.reject(new Error('broken'));
          }
          handled.push(m);
          return Promise.resolve();
        },
      });
      await broker.publish(name, { key: 'a', data: 1 });
      await broker.publish(name, { key: 'b', data: 2 });
      await testTool.until(() => failures === 2, { timeoutMs: waitMs, intervalMs: 50 });
      isBroken = false;
      // The moves to the dead letters may still be on their way: replay until both came back.
      let moved = 0;
      const until2 = Date.now() + waitMs;
      while (moved < 2 && Date.now() < until2) {
        moved += (await broker.replay(name, { idleMs: Math.min(waitMs, 3000) })).moved;
      }
      assert.equal(moved, 2);
      await testTool.until(() => handled.length === 2, { timeoutMs: waitMs, intervalMs: 50 });
      testMatch.same(handled.map((m) => m.data).sort(), [1, 2]);
      testMatch.same(handled.map((m) => m.key).sort(), ['a', 'b']);
      for (const m of handled) {
        testMatch.same(
          Object.keys(m.headers).filter((h) => h.startsWith('dlq-')),
          [],
        );
      }
      // Nothing is left: a replay moves nothing more.
      assert.equal((await broker.replay(name, { idleMs: 500 })).moved, 0);
      await sub.stop();
    });
  });

  describe(`single dead letters`, () => {
    test(`[broker-t654] the driver lists, replays by id and discards single dead letters, or refuses without touching one`, async () => {
      const name = topic('picked');
      used.push(name);
      let isBroken = true;
      const handled: unknown[] = [];
      const sub = await broker.subscribe({
        topics: name,
        purpose: purpose('picked'),
        fromBeginning: true,
        retries: 0,
        handler: (m) => {
          if (isBroken) {
            return Promise.reject(new Error('broken'));
          }
          handled.push(m.data);
          return Promise.resolve();
        },
      });
      if (!broker.deadLetterSupport.canSelect) {
        await assert.rejects(broker.replay(name, { id: 'x' }), DeveloperError);
        await assert.rejects(broker.discardDeadLetter(name, { id: 'x' }), DeveloperError);
        if (!broker.deadLetterSupport.canList) {
          await assert.rejects(broker.listDeadLetters(name), DeveloperError);
        }
        await sub.stop();
        return;
      }
      for (const data of [1, 2, 3, 4]) {
        await broker.publish(name, { data, headers: { 'event-id': `${name}-${String(data)}` } });
      }
      await testTool.until(async () => (await broker.listDeadLetters(name)).items.length === 4, {
        timeoutMs: waitMs,
        intervalMs: 100,
      });
      isBroken = false;
      // A list took nothing: the third goes back, the second is discarded, the rest stays.
      assert.equal((await broker.replay(name, { id: `${name}-3` })).moved, 1);
      await testTool.until(() => handled.length === 1, { timeoutMs: waitMs, intervalMs: 50 });
      await broker.discardDeadLetter(name, { id: `${name}-2` });
      const left = await broker.listDeadLetters(name);
      testMatch.same(
        left.items.map((i) => i.eventId),
        [`${name}-1`, `${name}-4`],
      );
      let moved = 0;
      const until = Date.now() + waitMs;
      while (moved < 2 && Date.now() < until) {
        moved += (await broker.replay(name, { idleMs: Math.min(waitMs, 1000) })).moved;
      }
      await testTool.until(() => handled.length === 3, { timeoutMs: waitMs, intervalMs: 50 });
      testMatch.same(handled, [3, 1, 4]);
      // What the replay moved is not listed again.
      testMatch.same((await broker.listDeadLetters(name)).items, []);
      await sub.stop();
    });
  });

  describe(`a list of dead letters`, () => {
    test(`[broker-t656] a list goes on by its cursor, takes nothing from a replay, and leaves out what a replay moved`, async () => {
      if (!broker.deadLetterSupport.canList) {
        return;
      }
      const name = topic('listed');
      used.push(name);
      testMatch.same(await broker.listDeadLetters(name), { items: [] });
      let isBroken = true;
      let handled = 0;
      const sub = await broker.subscribe({
        topics: name,
        purpose: purpose('listed'),
        fromBeginning: true,
        retries: 0,
        handler: () => {
          if (isBroken) {
            return Promise.reject(new Error('broken'));
          }
          handled++;
          return Promise.resolve();
        },
      });
      const ids = [1, 2, 3].map((i) => `${name}-${String(i)}`);
      for (const id of ids) {
        await broker.publish(name, { key: id, data: 1, headers: { 'event-id': id } });
      }
      await testTool.until(async () => (await broker.listDeadLetters(name)).items.length === 3, {
        timeoutMs: waitMs,
        intervalMs: 200,
      });
      const first = await broker.listDeadLetters(name, { limit: 2 });
      assert.equal(first.items.length, 2);
      const second = await broker.listDeadLetters(name, {
        limit: 2,
        ...(first.cursor === undefined ? {} : { cursor: first.cursor }),
      });
      testMatch.same([...first.items, ...second.items].map((i) => i.eventId).sort(), ids);
      isBroken = false;
      let moved = 0;
      const until = Date.now() + waitMs;
      while (moved < 3 && Date.now() < until) {
        moved += (await broker.replay(name, { idleMs: Math.min(waitMs, 3000) })).moved;
      }
      assert.equal(moved, 3);
      await testTool.until(() => handled === 3, { timeoutMs: waitMs, intervalMs: 50 });
      testMatch.same((await broker.listDeadLetters(name)).items, []);
      await sub.stop();
    });
  });

  describe(`deadline of a message`, () => {
    test(`[broker-t474] a message within its deadline runs with the time left, and the deadline of the publishing call is not sent`, async () => {
      const name = topic('order-timed');
      used.push(name);
      const got: { header: string | undefined; leftMs: number | undefined; data: number }[] = [];
      const sub = await broker.subscribe<number>({
        topics: name,
        purpose: purpose('timed'),
        fromBeginning: true,
        handler: (m) => {
          got.push({
            // A driver may change the case of a header name.
            header: Object.entries(m.headers).find(([h]) => h.toLowerCase() === 'deadline')?.[1],
            leftMs: callDeadline.remainingMs,
            data: m.data,
          });
          return Promise.resolve();
        },
      });
      const at = new Date(Date.now() + 600_000);
      await asl.run('test', async () => {
        // The publisher's own deadline: a message outlives the call that publishes it.
        callDeadline.set(waitMs);
        await broker.publish(name, { key: 'k', data: 1, deadline: at });
        await broker.publish(name, { key: 'k', data: 2 });
      });
      await testTool.until(() => got.length === 2, { timeoutMs: waitMs, intervalMs: 50 });
      const [timed, plain] = [...got].sort((a, b) => a.data - b.data);
      assert.equal(timed?.header, at.toISOString());
      const leftMs = timed.leftMs;
      assert.ok(leftMs !== undefined && leftMs > 0 && leftMs <= 600_000, `left ${String(leftMs)}`);
      testMatch.same(plain, { header: undefined, leftMs: undefined, data: 2 });
      await sub.stop();
    });

    test(`[broker-t475] a message past its deadline is not run and not sent to the dead letters; the next one runs`, async () => {
      const name = topic('order-expired');
      used.push(name);
      const dead: BrokerMessage[] = [];
      const run: number[] = [];
      const deadSub = await broker.subscribe({
        topics: `${name}.dlq`,
        purpose: purpose('expired-letters'),
        fromBeginning: true,
        handler: (m) => {
          dead.push(m);
          return Promise.resolve();
        },
      });
      const sub = await broker.subscribe<number>({
        topics: name,
        purpose: purpose('expired'),
        fromBeginning: true,
        retries: 0,
        handler: (m) => {
          if (m.data === 3) {
            return Promise.reject(new DeveloperError('leyyo.broker.test-failure', 'fails'));
          }
          run.push(m.data);
          return Promise.resolve();
        },
      });
      await broker.publish(name, { key: 'k', data: 1, deadline: Date.now() - 1000 });
      await broker.publish(name, { key: 'k', data: 2 });
      // A failed one behind them: once it is a dead letter, the late one before it was settled.
      await broker.publish(name, { key: 'k', data: 3 });
      await testTool.until(() => dead.length > 0 && run.length === 1, {
        timeoutMs: waitMs,
        intervalMs: 50,
      });
      testMatch.same(run, [2]);
      testMatch.same(
        dead.map((m) => m.data),
        [3],
      );
      await sub.stop();
      await deadSub.stop();
    });
  });

  describe(`binary payloads`, () => {
    test(`[broker-t572] a payload of bytes comes back byte for byte, from the dead letters too, where the driver carries bytes; any other driver refuses it by name and sends nothing`, async () => {
      const name = topic('parcel-sent');
      used.push(name);
      // A magic byte, then bytes no text holds.
      const sent = Uint8Array.from([0, 0, 0, 0, 7, 0xff, 0xfe, 0x80, 0x0d, 0x0a, 0x00, 0xc3]);
      const decoded: { topic: string; value: number[]; type: string | undefined }[] = [];
      brokerPayloadChecks.attach(broker.name, {
        outgoing: () => Promise.resolve({}),
        incoming: () => Promise.resolve(),
        binary: {
          has: (t) => t === name,
          encode: () => Promise.resolve({ value: sent, contentType: 'application/avro' }),
          decode: (t, payload) => {
            decoded.push({
              topic: t,
              value: [...payload.value],
              type: payload.headers['content-type'],
            });
            return Promise.resolve({ decoded: true });
          },
        },
      });
      try {
        if (!broker.canCarryBytes) {
          const refused = await broker.publish(name, { data: 1 }).then(
            () => undefined,
            (e: unknown) => e,
          );
          assert.ok(refused instanceof DeveloperError);
          assert.equal(refused.message.includes(name), true);
          assert.equal(
            testTool.codeOf(() => {
              broker.$leyyo.checkBytes(name);
            }),
            'leyyo.broker.unsupported-bytes',
          );
          return;
        }
        let isBroken = true;
        const got: unknown[] = [];
        const sub = await broker.subscribe({
          topics: name,
          purpose: purpose('parcels'),
          fromBeginning: true,
          retries: 0,
          handler: (m) => {
            if (isBroken) {
              isBroken = false;
              return Promise.reject(new DeveloperError('leyyo.broker.test-failure', 'fails'));
            }
            got.push(m.data);
            return Promise.resolve();
          },
        });
        await broker.publish(name, { key: 'k', data: { ignored: true } });
        await testTool.until(() => decoded.length === 1, { timeoutMs: waitMs, intervalMs: 50 });
        let moved = 0;
        const until = Date.now() + waitMs;
        while (moved < 1 && Date.now() < until) {
          moved += (await broker.replay(name, { idleMs: Math.min(waitMs, 3000) })).moved;
        }
        assert.equal(moved, 1);
        await testTool.until(() => got.length === 1, { timeoutMs: waitMs, intervalMs: 50 });
        testMatch.same(got, [{ decoded: true }]);
        const expected = { topic: name, value: [...sent], type: 'application/avro' };
        testMatch.same(decoded, [expected, expected]);
        await sub.stop();
      } finally {
        brokerPayloadChecks.$testReset();
      }
    });
  });

  describe(`a hook attached late`, () => {
    test(`[broker-t569] a hook attached after the consumers started learns their topics and the declared ones once, and what is subscribed, read and published from then on`, async () => {
      const got: string[] = [];
      const handler = (m: BrokerMessage): Promise<void> => {
        got.push(m.topic);
        return Promise.resolve();
      };
      const created = topic('late-created');
      const paid = topic('late-paid');
      const shipped = topic('late-shipped');
      used.push(created, paid);
      const early = await broker.subscribe({
        topics: created,
        purpose: purpose('late'),
        fromBeginning: true,
        reason: 'bills every order',
        handler,
      });
      broker.declare(shipped);
      try {
        /** What the hook was told of this connection, each time: `role target`. */
        const declared: string[] = [];
        const observed: string[] = [];
        const events: MessagingEndpoint[] = [];
        const note = (into: string[]) => (e: MessagingEndpoint) => {
          if (e.source === broker.name) {
            into.push(`${e.role} ${e.target}`);
            events.push(e);
          }
        };
        // The endpoints declared before it are read again from the connection.
        sourceHooks.hook({ endpointDeclared: note(declared), endpointObserved: note(observed) });
        const before = [`reader ${created}`, `writer ${shipped}`];
        await testTool.until(() => declared.length >= 2, { timeoutMs: waitMs, intervalMs: 20 });
        testMatch.same([...declared].sort(), before);
        testMatch.like(
          events.find((e) => e.role === 'reader'),
          {
            area: 'broker',
            tech: broker.tech,
            mode: 'shared',
            group: early.group,
            purpose: purpose('late'),
            reason: 'bills every order',
            kind: 'declared',
          },
        );
        testMatch.same(observed, []);
        const late = await broker.subscribe({
          topics: paid,
          purpose: purpose('late-paid'),
          fromBeginning: true,
          handler,
        });
        try {
          await broker.publish(created, { data: 1 });
          await broker.publish(created, { data: 2 });
          await broker.publish(paid, { data: 3 });
          await testTool.until(() => got.length === 3, { timeoutMs: waitMs, intervalMs: 20 });
          await testTool.settle(50);
        } finally {
          await late.stop();
        }
        // Each once, however often it is used.
        testMatch.same([...declared].sort(), [...before, `reader ${paid}`].sort());
        testMatch.same(
          [...observed].sort(),
          [`reader ${created}`, `reader ${paid}`, `writer ${created}`, `writer ${paid}`].sort(),
        );
        testMatch.same([...got].sort(), [created, created, paid].sort());
      } finally {
        sourceHooks.$testReset();
        messagingHookTool.$testReset();
        await early.stop();
      }
    });
  });

  describe(`checks`, () => {
    test(`[broker-t87] refuses bad topics, purposes and reserved headers`, async () => {
      await assert.rejects(broker.publish('Orders', { data: 1 }), DeveloperError);
      await assert.rejects(broker.publish('orders', { data: 1 }), DeveloperError);
      await assert.rejects(broker.publish(topic('x.dlq'), { data: 1 }), DeveloperError);
      await assert.rejects(
        broker.publish(topic('x'), { data: 1, headers: { 'correlation-id': 'mine' } }),
        DeveloperError,
      );
      await assert.rejects(
        broker.subscribe({ topics: topic('x'), purpose: 'Bad', handler: () => Promise.resolve() }),
        DeveloperError,
      );
    });

    test(`[broker-t88] a broadcast group carries the instance`, async () => {
      const name = topic('cache-cleared');
      used.push(name);
      const sub = await broker.subscribe({
        topics: name,
        purpose: purpose('local-cache'),
        isBroadcast: true,
        handler: () => Promise.resolve(),
      });
      assert.equal(sub.group.split('.').length, 3);
      await sub.stop();
    });

    test(`[broker-t89] fails with BrokerUnavailableError once closed`, async () => {
      await broker.close();
      await assert.rejects(broker.publish(topic('late'), { data: 1 }), BrokerUnavailableError);
      await broker.connect();
    });
  });

  describe(`hook transport`, () => {
    test(`[broker-t90] the first request of a channel gets its answer, also when it comes back at once`, async () => {
      // A channel of this run only: leyyo.<prefix>.ping and its .reply.
      const channel = `${prefix}.ping`;
      used.push(`leyyo.${channel}`, `leyyo.${channel}.reply`);
      await brokerHookReplier(broker, { group: purpose('replier') }).answer(channel, (q) =>
        Promise.resolve({ pong: (q as { n: number }).n }),
      );
      const transport = brokerHookTransport(broker, {
        group: purpose('asker'),
        instance: 'pod-a',
        timeoutMs: waitMs,
      });
      testMatch.same(await transport.request(channel, { n: 1 }), { pong: 1 });
      testMatch.same(await transport.request(channel, { n: 2 }), { pong: 2 });
    });
  });

  describe(`from a handler`, () => {
    test(`[broker-t91] a handler stops its own subscription without waiting for itself`, async () => {
      const name = topic('stopped-inside');
      used.push(name);
      const finished: boolean[] = [];
      const started = Date.now();
      const sub = await broker.subscribe<number>({
        topics: name,
        purpose: purpose('stopping'),
        fromBeginning: true,
        // Short: a stop that waits for its own handler times out.
        handlerTimeoutMs: 2000,
        handler: async (m) => {
          await sub.stop();
          finished.push(!m.signal.aborted);
        },
      });
      await broker.publish(name, { data: 1 });
      await testTool.until(() => finished.length > 0, { timeoutMs: waitMs, intervalMs: 50 });
      assert.equal(finished[0], true);
      assert.ok(Date.now() - started < waitMs);
    });

    test(`[broker-t92] a handler closes its own broker without waiting for itself`, async () => {
      const name = topic('closed-inside');
      used.push(name);
      const finished: boolean[] = [];
      await broker.subscribe<number>({
        topics: name,
        purpose: purpose('closing'),
        fromBeginning: true,
        handlerTimeoutMs: 2000,
        handler: async (m) => {
          if (finished.length === 0) {
            await broker.close();
            finished.push(!m.signal.aborted);
          }
        },
      });
      await broker.publish(name, { data: 1 });
      await testTool.until(() => finished.length > 0, { timeoutMs: waitMs, intervalMs: 50 });
      assert.equal(finished[0], true);
      assert.equal(broker.isConnected, false);
      await broker.connect();
    });
  });
}
