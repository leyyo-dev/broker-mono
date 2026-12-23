import { describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { brokers as brokersPool } from '@leyyo/broker';
import { brokerSuite } from '@leyyo/broker-testing';
import { BrokerKafka, kafkaCall } from '@leyyo/broker-kafka';
import { vitestKit } from '@leyyo/test/vitest';

// Runs against a real cluster when BROKER_KAFKA_BROKERS is set (locally `ly-kafka-test`,
// `localhost:39095`); skipped otherwise. Every run uses topics of its own and deletes them at the end.
const brokers = testTool.envOf('BROKER_KAFKA')['brokers'];
// The catalog runs two servers of the Kafka protocol: `ly-redpanda` is the one on port 49092.
const REAL_RUN_TARGET = (brokers ?? '').includes(':49092')
  ? 'Redpanda v26.2.7 (redpandadata/redpanda:v26.2.7)'
  : 'Apache Kafka 4.1.0 (apache/kafka:4.1.0)';

describe.skipIf(brokers === undefined)(
  'kafka',
  () => {
    vitestKit.useRealRun({
      package: '@leyyo/broker-kafka',
      target: REAL_RUN_TARGET,
      kind: 'container',
    });
    test('[broker-t428] a replacement consumer reads an uncommitted record after deferred poll startup fails', async () => {
      const prefix = 'recover' + String(process.pid) + 'x' + String(Date.now());
      const topic = prefix + '.work';
      const broker = BrokerKafka.create(prefix)
        .configure({ brokers: (brokers ?? '').split(';'), partitions: 1 })
        .attach();
      await broker.connect();
      const driver = broker as unknown as { _startReading(...args: unknown[]): Promise<void> };
      const start = vi
        .spyOn(driver, '_startReading')
        .mockRejectedValueOnce(
          Object.assign(new Error('injected native state failure'), { code: -172 }),
        );
      const activation = Promise.withResolvers<boolean>();
      const seen: unknown[] = [];
      const admin = broker.native.admin();
      await admin.connect();
      const sub = await broker.subscribe({
        topics: topic,
        purpose: prefix,
        fromBeginning: true,
        activationOutcome: activation.promise,
        handler: (message) => {
          seen.push(message.data);
          return Promise.resolve();
        },
      });
      try {
        await broker.publish(topic, { data: 1 });
        assert.equal(start.mock.calls.length, 0);
        activation.resolve(true);
        await vi.waitFor(
          () => {
            assert.deepEqual(seen, [1]);
          },
          { timeout: 15_000 },
        );
        assert.equal(start.mock.calls.length, 2);
      } finally {
        activation.resolve(false);
        start.mockRestore();
        await sub.stop();
        await broker.close();
        await admin.deleteTopics({ topics: [topic, topic + '.dlq'] });
        // An empty group whose last offsets went with its topic is gone at once on Redpanda
        // (DeleteGroups answers GROUP_ID_NOT_FOUND); Apache Kafka keeps it until its next cleanup.
        const known = new Set((await admin.listGroups()).groups.map((g) => g.groupId));
        if (known.has(sub.group)) {
          await admin.deleteGroups([sub.group]);
        }
        await admin.disconnect();
      }
    }, 25_000);

    test('[broker-t435] a new group gated on the start reads what was published after it subscribed', async () => {
      const prefix = 'gated' + String(process.pid) + 'x' + String(Date.now());
      const topic = prefix + '.work';
      const broker = BrokerKafka.create(prefix)
        .configure({ brokers: (brokers ?? '').split(';'), partitions: 1 })
        .attach();
      await broker.connect();
      const activation = Promise.withResolvers<boolean>();
      const seen: unknown[] = [];
      const admin = broker.native.admin();
      await admin.connect();
      await broker.publish(topic, { data: 'before' });
      const sub = await broker.subscribe({
        topics: topic,
        purpose: prefix,
        activationOutcome: activation.promise,
        handler: (message) => {
          seen.push(message.data);
          return Promise.resolve();
        },
      });
      try {
        await broker.publish(topic, { data: 'between' });
        await testTool.settle(500);
        activation.resolve(true);
        await broker.publish(topic, { data: 'after' });
        await vi.waitFor(
          () => {
            assert.deepEqual(seen, ['between', 'after']);
          },
          { timeout: 20_000 },
        );
      } finally {
        activation.resolve(false);
        await sub.stop();
        await broker.close();
        await admin.deleteTopics({ topics: [topic, topic + '.dlq'] });
        const known = new Set((await admin.listGroups()).groups.map((g) => g.groupId));
        if (known.has(sub.group)) {
          await admin.deleteGroups([sub.group]);
        }
        await admin.disconnect();
      }
    }, 30_000);

    brokerSuite(
      2,
      async (prefix) => {
        const broker = BrokerKafka.create(prefix)
          .configure({ brokers: (brokers ?? '').split(';'), partitions: 1 })
          .attach();
        await broker.connect();
        const kafka = broker.native;
        return {
          broker,
          dispose: async (topics, groups) => {
            const admin = kafka.admin();
            await admin.connect();
            const existing = new Set(await admin.listTopics());
            await admin.deleteTopics({ topics: topics.filter((t) => existing.has(t)) });
            // A group that never received a message does not exist on the cluster.
            const known = new Set((await admin.listGroups()).groups.map((g) => g.groupId));
            const ours = [...new Set(groups)].filter((g) => known.has(g));
            if (ours.length > 0) {
              await admin.deleteGroups(ours);
            }
            await admin.disconnect();
          },
        };
      },
      60_000,
    );

    describe('kafka call fields', () => {
      test('[broker-t203] a received message has its partition and offset in the context', async () => {
        const prefix = `f${String(process.pid)}x${String(Date.now())}`;
        const topic = `${prefix}.order-placed`;
        const broker = BrokerKafka.create(prefix)
          .configure({ brokers: (brokers ?? '').split(';'), partitions: 1 })
          .attach();
        await broker.connect();
        const seen: { partition: number | undefined; offset: string | undefined }[] = [];
        const sub = await broker.subscribe({
          topics: topic,
          purpose: `${prefix}-fields`,
          fromBeginning: true,
          handler: () => {
            seen.push({ partition: kafkaCall.partition, offset: kafkaCall.offset });
            return Promise.resolve();
          },
        });
        try {
          await broker.publish(topic, { data: 1 });
          const end = Date.now() + 60_000;
          while (seen.length === 0 && Date.now() < end) {
            await testTool.settle(50);
          }
          testMatch.same(seen, [{ partition: 0, offset: '0' }]);
        } finally {
          await sub.stop();
          const admin = broker.native.admin();
          await admin.connect();
          await admin.deleteTopics({ topics: [topic, `${topic}.dlq`] });
          const known = new Set((await admin.listGroups()).groups.map((g) => g.groupId));
          if (known.has(sub.group)) {
            await admin.deleteGroups([sub.group]);
          }
          await admin.disconnect();
          await broker.close();
        }
      }, 90_000);
    });

    describe('endpoints', () => {
      test('[broker-t204] the partitions of the instance go up after the rebalance', async () => {
        const prefix = `a${String(process.pid)}x${String(Date.now())}`;
        const topic = `${prefix}.order-placed`;
        const assigned: unknown[] = [];
        brokersPool.hook({ endpointAssigned: (e) => void assigned.push(e.details) });
        const broker = BrokerKafka.create(prefix)
          .configure({ brokers: (brokers ?? '').split(';'), partitions: 2 })
          .attach();
        await broker.connect();
        const sub = await broker.subscribe({
          topics: topic,
          purpose: `${prefix}-assign`,
          handler: () => Promise.resolve(),
        });
        try {
          const end = Date.now() + 60_000;
          while (assigned.length === 0 && Date.now() < end) {
            await testTool.settle(100);
          }
          testMatch.same(assigned.at(-1), { partitions: [0, 1] });
        } finally {
          await sub.stop();
          const admin = broker.native.admin();
          await admin.connect();
          await admin.deleteTopics({ topics: [topic, `${topic}.dlq`] });
          const known = new Set((await admin.listGroups()).groups.map((g) => g.groupId));
          if (known.has(sub.group)) {
            await admin.deleteGroups([sub.group]);
          }
          await admin.disconnect();
          await broker.close();
          brokersPool.$testReset();
        }
      }, 90_000);
    });

    describe('partitions at once', () => {
      /** A broker with two partitions per topic, a topic and the cleanup of both. */
      const open = async (letter: string, options: object) => {
        const prefix = `${letter}${String(process.pid)}x${String(Date.now())}`;
        const topic = `${prefix}.order-placed`;
        const broker = BrokerKafka.create(prefix)
          .configure({ brokers: (brokers ?? '').split(';'), partitions: 2, ...options })
          .attach();
        await broker.connect();
        const close = async (group: string): Promise<void> => {
          const admin = broker.native.admin();
          await admin.connect();
          await admin.deleteTopics({ topics: [topic, `${topic}.dlq`] });
          const known = new Set((await admin.listGroups()).groups.map((g) => g.groupId));
          if (known.has(group)) {
            await admin.deleteGroups([group]);
          }
          await admin.disconnect();
          await broker.close();
        };
        return { prefix, topic, broker, close };
      };
      /** 20 keys spread the messages over both partitions; each key's numbers come in order. */
      const KEYS = Array.from({ length: 20 }, (_, i) => `k${String(i)}`);
      const waitFor = async (done: () => boolean): Promise<void> => {
        const end = Date.now() + 60_000;
        while (!done() && Date.now() < end) {
          await testTool.settle(50);
        }
      };
      /**
       * Right after an assignment the library hands the first message to the one worker it ran
       * before the partitions came, and starts the others once that message is done; a first
       * message handled at once lets the test begin with every worker running.
       */
      const warmUp = async (
        broker: BrokerKafka,
        topic: string,
        isWarm: () => boolean,
      ): Promise<void> => {
        await broker.publish(topic, { key: 'warm', data: { key: 'warm', seq: 0 } });
        await waitFor(isWarm);
        assert.equal(isWarm(), true);
      };

      test('[broker-t314] a message in hand on one partition does not hold the other', async () => {
        const { prefix, topic, broker, close } = await open('p', { concurrency: 2 });
        let release: () => void = () => undefined;
        const held = new Promise<void>((resolve) => {
          release = resolve;
        });
        let first: number | undefined;
        const seen: { partition: number; key: string; seq: number }[] = [];
        let passedWhileHeld = false;
        let warm = false;
        const sub = await broker.subscribe({
          topics: topic,
          purpose: `${prefix}-parallel`,
          fromBeginning: true,
          handler: async (message) => {
            const partition = kafkaCall.partition ?? -1;
            const { key, seq } = message.data as { key: string; seq: number };
            if (key === 'warm') {
              warm = true;
              return;
            }
            if (first === undefined) {
              first = partition;
              // Held until a message of the other partition is handled, or 30 s.
              await Promise.race([held, testTool.settle(30_000)]);
            } else if (partition !== first) {
              passedWhileHeld ||= seen.length === 0;
              release();
            }
            seen.push({ partition, key, seq });
          },
        });
        try {
          await warmUp(broker, topic, () => warm);
          for (const seq of [1, 2]) {
            for (const key of KEYS) {
              await broker.publish(topic, { key, data: { key, seq } });
            }
          }
          await waitFor(() => seen.length === KEYS.length * 2);
          assert.equal(passedWhileHeld, true);
          assert.equal(seen.length, KEYS.length * 2);
          for (const key of KEYS) {
            testMatch.same(
              seen.filter((m) => m.key === key).map((m) => m.seq),
              [1, 2],
            );
          }
        } finally {
          release();
          await sub.stop();
          await close(sub.group);
        }
      }, 120_000);

      test('[broker-t315] a retry holds only its own partition; every key keeps its order', async () => {
        const { prefix, topic, broker, close } = await open('r', {
          concurrency: 2,
          retries: 2,
          retryDelayMs: 1_000,
        });
        let failing: string | undefined;
        let failures = 0;
        let failingPartition: number | undefined;
        const handled: { partition: number; key: string; seq: number }[] = [];
        let otherWhileFailing = 0;
        let warm = false;
        const sub = await broker.subscribe({
          topics: topic,
          purpose: `${prefix}-retry`,
          fromBeginning: true,
          handler: (message) => {
            const partition = kafkaCall.partition ?? -1;
            const { key, seq } = message.data as { key: string; seq: number };
            if (key === 'warm') {
              warm = true;
              return Promise.resolve();
            }
            const id = `${key}:${String(seq)}`;
            if (failing === undefined) {
              failing = id;
              failingPartition = partition;
            }
            if (id === failing && failures < 2) {
              failures++;
              return Promise.reject(new Error('not yet'));
            }
            if (id !== failing && partition !== failingPartition && failures < 2) {
              otherWhileFailing++;
            }
            handled.push({ partition, key, seq });
            return Promise.resolve();
          },
        });
        try {
          await warmUp(broker, topic, () => warm);
          for (const seq of [1, 2, 3]) {
            for (const key of KEYS) {
              await broker.publish(topic, { key, data: { key, seq } });
            }
          }
          await waitFor(() => handled.length === KEYS.length * 3);
          assert.equal(failures, 2);
          assert.equal(otherWhileFailing > 0, true);
          assert.equal(handled.length, KEYS.length * 3);
          for (const key of KEYS) {
            testMatch.same(
              handled.filter((m) => m.key === key).map((m) => m.seq),
              [1, 2, 3],
            );
          }
        } finally {
          await sub.stop();
          await close(sub.group);
        }
      }, 120_000);
    });
  },
  180_000,
);
