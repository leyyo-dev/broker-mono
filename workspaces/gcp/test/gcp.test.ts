import { describe } from 'vitest';
import { brokerSuite } from '@leyyo/broker/testing';
import { GooglePubSubBroker, pubsub } from '@leyyo/broker-gcp';

// Runs against the Pub/Sub emulator when PUBSUB_EMULATOR_HOST is set (e.g. `localhost:8085`);
// skipped otherwise. Every run uses topics and subscriptions of its own and deletes them.
const emulator = process.env['PUBSUB_EMULATOR_HOST'];
const projectId = 'leyyo-test';

describe.skipIf(emulator === undefined)(
  '[2] gcp',
  () => {
    brokerSuite(
      2,
      async (prefix) => {
        const broker = GooglePubSubBroker.create(prefix).gcp({ projectId }).attach();
        await broker.connect();
        return {
          broker,
          // The suite closes the broker first, so the cleanup opens a client of its own.
          dispose: async (topics) => {
            const client = new pubsub.PubSub({ projectId });
            const ours = new Set(topics.map((t) => client.topic(t).name));
            const [subscriptions] = await client.getSubscriptions();
            for (const s of subscriptions) {
              const topic = (s.metadata?.topic as string | undefined) ?? '';
              if (ours.has(topic)) {
                await s.delete();
              }
            }
            for (const topic of topics) {
              await client
                .topic(topic)
                .delete()
                .catch(() => undefined);
            }
            await client.close();
          },
        };
      },
      15_000,
    );
  },
  120_000,
);
