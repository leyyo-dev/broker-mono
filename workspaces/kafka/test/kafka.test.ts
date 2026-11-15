import { describe, test } from 'vitest';
import { testMatch, testTool } from '@leyyo/core/testing';
import { brokers as brokersPool } from '@leyyo/broker';
import { brokerSuite } from '@leyyo/broker/testing';
import { BrokerKafka, kafkaCall } from '@leyyo/broker-kafka';

// Runs against a real cluster when BROKER_KAFKA_BROKERS is set (e.g. `localhost:9094` of the local docker
// Kafka); skipped otherwise. Every run uses topics of its own and deletes them at the end.
const brokers = testTool.envOf('BROKER_KAFKA')['brokers'];

describe.skipIf(brokers === undefined)(
  '[2] kafka',
  () => {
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

    describe('[2.4] kafka call fields', () => {
      test('[2.4.1] a received message has its partition and offset in the context', async () => {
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

    describe('[2.5] endpoints', () => {
      test('[2.5.1] the partitions of the instance go up after the rebalance', async () => {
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
  },
  180_000,
);
