import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { asl, DeveloperError, messaging } from '@leyyo/core';
import {
  brokerHookReplier,
  brokerHookTransport,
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
}

/** Opens a broker; `prefix` is unique per call, so suites never share topics. */
export type BrokerSuiteFactory = (prefix: string) => Promise<BrokerSuiteTarget>;

/** Waits until the check passes or the time is up. */
async function until(check: () => boolean, timeoutMs: number): Promise<void> {
  const end = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() > end) {
      throw new Error('timed out');
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
}

/**
 * The behaviour every broker driver must have:
 * `brokerSuite(2, async (prefix) => ({ broker: ..., dispose: ... }), 30_000)`. The suite closes the
 * broker at the end, after `dispose`.
 */
export function brokerSuite(file: number, create: BrokerSuiteFactory, waitMs = 5000): void {
  const n = String(file);
  const prefix = `t${String(process.pid)}x${String(Date.now())}`;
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

  describe(`[${n}.1] publish and consume`, () => {
    it(`[${n}.1.1] delivers the data, key, version and correlation id`, async () => {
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
      await until(() => got.length === 1, waitMs);
      expect(got[0]).toMatchObject({
        topic: name,
        key: 'o1',
        data: { orderId: 1 },
        dataVersion: 2,
      });
      expect(got[0]?.headers['correlation-id']).toBe('corr-1');
      expect(correlations).toEqual(['corr-1']);
      expect(sub.group.endsWith(`.${prefix}-roundtrip`)).toBe(true);
      await sub.stop();
    });

    it(`[${n}.1.2] every group gets every message`, async () => {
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
      await until(() => a.length === 3 && b.length === 3, waitMs);
      expect(a).toEqual([1, 2, 3]);
      expect(b).toEqual([1, 2, 3]);
      await subA.stop();
      await subB.stop();
    });

    it(`[${n}.1.3] writes the messaging fields of every attempt`, async () => {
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
      await until(() => seen.length === 2, waitMs);
      const fields = { system: broker.tech, destination: name, group: sub.group };
      expect(seen).toEqual([
        { ...fields, attempt: 1 },
        { ...fields, attempt: 2 },
      ]);
      await sub.stop();
    });
  });

  describe(`[${n}.2] failures`, () => {
    it(`[${n}.2.1] tries a failed message again`, async () => {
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
      await until(() => calls === 3, waitMs);
      await sub.stop();
    });

    it(`[${n}.2.2] moves a message to the dead letters after its tries`, async () => {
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
      await until(() => dead.length === 1, waitMs);
      expect(dead[0]).toMatchObject({ key: 'k', data: { a: 1 } });
      expect(dead[0]?.headers).toMatchObject({
        'dlq-error': 'Error',
        'dlq-attempts': '2',
        'dlq-topic': name,
      });
      await sub.stop();
      await deadSub.stop();
    });

    it(`[${n}.2.3] replays the dead letters to their topic, without the dlq headers`, async () => {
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
      await until(() => failures === 2, waitMs);
      isBroken = false;
      // The moves to the dead letters may still be on their way: replay until both came back.
      let moved = 0;
      const until2 = Date.now() + waitMs;
      while (moved < 2 && Date.now() < until2) {
        moved += (await broker.replay(name, { idleMs: Math.min(waitMs, 3000) })).moved;
      }
      expect(moved).toBe(2);
      await until(() => handled.length === 2, waitMs);
      expect(handled.map((m) => m.data).sort()).toEqual([1, 2]);
      expect(handled.map((m) => m.key).sort()).toEqual(['a', 'b']);
      for (const m of handled) {
        expect(Object.keys(m.headers).filter((h) => h.startsWith('dlq-'))).toEqual([]);
      }
      // Nothing is left: a replay moves nothing more.
      expect((await broker.replay(name, { idleMs: 500 })).moved).toBe(0);
      await sub.stop();
    });
  });

  describe(`[${n}.3] checks`, () => {
    it(`[${n}.3.1] refuses bad topics, purposes and reserved headers`, async () => {
      await expect(broker.publish('Orders', { data: 1 })).rejects.toThrow(DeveloperError);
      await expect(broker.publish('orders', { data: 1 })).rejects.toThrow(DeveloperError);
      await expect(broker.publish(topic('x.dlq'), { data: 1 })).rejects.toThrow(DeveloperError);
      await expect(
        broker.publish(topic('x'), { data: 1, headers: { 'correlation-id': 'mine' } }),
      ).rejects.toThrow(DeveloperError);
      await expect(
        broker.subscribe({ topics: topic('x'), purpose: 'Bad', handler: () => Promise.resolve() }),
      ).rejects.toThrow(DeveloperError);
    });

    it(`[${n}.3.2] a broadcast group carries the instance`, async () => {
      const name = topic('cache-cleared');
      used.push(name);
      const sub = await broker.subscribe({
        topics: name,
        purpose: purpose('local-cache'),
        isBroadcast: true,
        handler: () => Promise.resolve(),
      });
      expect(sub.group.split('.').length).toBe(3);
      await sub.stop();
    });

    it(`[${n}.3.3] fails with BrokerUnavailableError once closed`, async () => {
      await broker.close();
      await expect(broker.publish(topic('late'), { data: 1 })).rejects.toThrow(
        BrokerUnavailableError,
      );
      await broker.connect();
    });
  });

  describe(`[${n}.6] hook transport`, () => {
    it(`[${n}.6.1] the first request of a channel gets its answer, also when it comes back at once`, async () => {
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
      expect(await transport.request(channel, { n: 1 })).toEqual({ pong: 1 });
      expect(await transport.request(channel, { n: 2 })).toEqual({ pong: 2 });
    });
  });
}
