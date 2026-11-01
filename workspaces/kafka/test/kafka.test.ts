import { describe } from 'vitest';
import { brokerSuite } from '@leyyo/broker/testing';
import { KafkaBroker } from '@leyyo/broker-kafka';

// Runs against a real cluster when KAFKA_BROKERS is set (e.g. `localhost:9094` of the local docker
// Kafka); skipped otherwise. Every run uses topics of its own and deletes them at the end.
const brokers = process.env['KAFKA_BROKERS'];

describe.skipIf(brokers === undefined)(
  '[2] kafka',
  () => {
    brokerSuite(
      2,
      async (prefix) => {
        const broker = KafkaBroker.create(prefix)
          .kafka({ brokers: (brokers ?? '').split(';'), partitions: 1 })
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
  },
  180_000,
);
