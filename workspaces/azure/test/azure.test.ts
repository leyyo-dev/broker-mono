import { describe } from 'vitest';
import { brokerSuite } from '@leyyo/broker/testing';
import { AzureServiceBusBroker, serviceBus } from '@leyyo/broker-azure';

// Runs against Service Bus (or its emulator) when AZURE_SERVICEBUS_CONNECTION_STRING is set;
// AZURE_SERVICEBUS_ADMIN_CONNECTION_STRING gives the emulator's management port. Skipped otherwise.
// Every run uses topics of its own and deletes them, with their subscriptions.
const connectionString = process.env['AZURE_SERVICEBUS_CONNECTION_STRING'];
const adminConnectionString =
  process.env['AZURE_SERVICEBUS_ADMIN_CONNECTION_STRING'] ?? connectionString ?? '';

describe.skipIf(connectionString === undefined)(
  '[2] azure',
  () => {
    brokerSuite(
      2,
      async (prefix) => {
        const broker = AzureServiceBusBroker.create(prefix)
          .azure({ connectionString: connectionString ?? '', adminConnectionString })
          .attach();
        await broker.connect();
        return {
          broker,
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
