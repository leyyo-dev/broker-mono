import { describe } from 'vitest';
import { testTool } from '@leyyo/core/testing';
import { brokerSuite } from '@leyyo/broker-testing';
import { BrokerGcp } from '@leyyo/broker-gcp';
import { pubsub } from '@leyyo/broker-gcp/sdk';
import { vitestKit } from '@leyyo/test/vitest';

// Runs against the Pub/Sub emulator when BROKER_GCP_EMULATOR_HOST is set (locally
// `ly-pubsub-emulator`, `127.0.0.1:38085`); skipped otherwise. Every run uses topics and subscriptions of its own and deletes them.
const emulator = testTool.envOf('BROKER_GCP')['emulatorHost'];
const projectId = 'leyyo-test';

describe.skipIf(emulator === undefined)(
  'gcp',
  () => {
    vitestKit.useRealRun({
      package: '@leyyo/broker-gcp',
      target: 'Pub/Sub emulator (gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators)',
      kind: 'emulator',
    });
    brokerSuite(
      2,
      async (prefix) => {
        const broker = BrokerGcp.create(prefix)
          .configure({ projectId, emulatorHost: emulator ?? '' })
          .attach();
        await broker.connect();
        return {
          broker,
          // The suite closes the broker first, so the cleanup opens a client of its own.
          dispose: async (topics) => {
            const client = new pubsub.PubSub({
              projectId,
              apiEndpoint: emulator ?? '',
              emulatorMode: true,
            });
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
