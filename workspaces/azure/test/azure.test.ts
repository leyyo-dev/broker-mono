import { describe } from 'vitest';
import { testTool } from '@leyyo/core/testing';
import { brokerSuite } from '@leyyo/broker-testing';
import { BrokerAzure } from '@leyyo/broker-azure';
import { serviceBus } from '@leyyo/broker-azure/sdk';
import { vitestKit } from '@leyyo/test/vitest';

// Runs against Service Bus (or its emulator) when BROKER_AZURE_CONNECTION_STRING is set;
// BROKER_AZURE_ADMIN_CONNECTION_STRING gives the emulator's management port. Skipped otherwise.
// Every run uses topics of its own and deletes them, with their subscriptions.
const env = testTool.envOf('BROKER_AZURE');
const connectionString = env['connectionString'];
const adminConnectionString = env['adminConnectionString'] ?? connectionString ?? '';
// The catalog has no Service Bus: the connection string says whether it is the emulator.
const IS_EMULATOR = /(^|;)\s*UseDevelopmentEmulator\s*=\s*[^;\s]/.test(connectionString ?? '');

describe.skipIf(connectionString === undefined)(
  'azure',
  () => {
    vitestKit.useRealRun({
      package: '@leyyo/broker-azure',
      target: IS_EMULATOR ? 'Azure Service Bus emulator' : 'Azure Service Bus',
      kind: IS_EMULATOR ? 'emulator' : 'account',
    });
    brokerSuite(
      2,
      async (prefix) => {
        const broker = BrokerAzure.create(prefix)
          .configure({ connectionString: connectionString ?? '', adminConnectionString })
          .attach();
        await broker.connect();
        return {
          broker,
          readsLag: true,
          // The suite closes the broker first, so the cleanup opens a client of its own.
          dispose: async (topics) => {
            const admin = new serviceBus.ServiceBusAdministrationClient(adminConnectionString);
            for (const topic of topics) {
              if (await admin.topicExists(topic)) {
                await admin.deleteTopic(topic);
              }
            }
          },
        };
      },
      20_000,
    );
  },
  180_000,
);
