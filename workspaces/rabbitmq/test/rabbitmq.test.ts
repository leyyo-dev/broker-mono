import { describe } from 'vitest';
import { testTool } from '@leyyo/core/testing';
import { brokerSuite } from '@leyyo/broker/testing';
import { BrokerRabbitmq } from '@leyyo/broker-rabbitmq';
import { Connection } from 'rabbitmq-client';

// Runs against a real server when BROKER_RABBITMQ_URL is set (e.g. `amqp://guest:guest@localhost:5672`);
// skipped otherwise. Every run uses exchanges and queues of its own and deletes them at the end.
const url = testTool.envOf('BROKER_RABBITMQ')['url'];

describe.skipIf(url === undefined)(
  '[2] rabbitmq',
  () => {
    brokerSuite(
      2,
      async (prefix) => {
        const broker = BrokerRabbitmq.create(prefix)
          .configure({ url: url ?? '' })
          .attach();
        await broker.connect();
        return {
          broker,
          // The suite closes the broker first, so the cleanup opens a connection of its own.
          dispose: async (topics, groups) => {
            const client = new Connection(url ?? '');
            await client.onConnect(10_000);
            // Dead-letter topics have a queue of their own, named like them.
            for (const queue of [
              ...new Set([...groups, ...topics.filter((t) => t.endsWith('.dlq'))]),
            ]) {
              await client.queueDelete({ queue });
            }
            for (const exchange of topics) {
              await client.exchangeDelete({ exchange });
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
