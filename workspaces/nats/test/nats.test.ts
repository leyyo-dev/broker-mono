import { describe, expect, it } from 'vitest';
import { brokerSuite } from '@leyyo/broker/testing';
import { BrokerNats, natsCall } from '@leyyo/broker-nats';
import { jetstreamManager } from '@nats-io/jetstream';
import { connect } from '@nats-io/transport-node';

// Runs against a real server with JetStream when BROKER_NATS_SERVERS is set (e.g. `localhost:4222`);
// skipped otherwise. Every run uses streams of its own and deletes them (with their consumers).
const servers = process.env['BROKER_NATS_SERVERS'];

/** Deletes the streams of the topics through a connection of its own. */
async function dropStreams(topics: readonly string[]): Promise<void> {
  const client = await connect({ servers: (servers ?? '').split(';') });
  const jsm = await jetstreamManager(client);
  for (const topic of topics) {
    await jsm.streams.delete(BrokerNats.streamOf(topic)).catch(() => false);
  }
  await client.close();
}

describe.skipIf(servers === undefined)(
  '[2] nats',
  () => {
    brokerSuite(
      2,
      async (prefix) => {
        const broker = BrokerNats.create(prefix)
          .configure({ servers: (servers ?? '').split(';') })
          .attach();
        await broker.connect();
        // The suite closes the broker first, so the cleanup connects on its own.
        return { broker, dispose: (topics) => dropStreams(topics) };
      },
      15_000,
    );

    describe('[2.4] nats call fields', () => {
      it('[2.4.1] a received message has its stream and sequence in the context', async () => {
        const prefix = `f${String(process.pid)}x${String(Date.now())}`;
        const topic = `${prefix}.order-placed`;
        const broker = BrokerNats.create(prefix)
          .configure({ servers: (servers ?? '').split(';') })
          .attach();
        await broker.connect();
        const seen: { stream: string | undefined; sequence: number | undefined }[] = [];
        const sub = await broker.subscribe({
          topics: topic,
          purpose: `${prefix}-fields`,
          fromBeginning: true,
          handler: () => {
            seen.push({ stream: natsCall.stream, sequence: natsCall.sequence });
            return Promise.resolve();
          },
        });
        try {
          await broker.publish(topic, { data: 1 });
          const end = Date.now() + 15_000;
          while (seen.length === 0 && Date.now() < end) {
            await new Promise((resolve) => setTimeout(resolve, 50));
          }
          expect(seen).toEqual([{ stream: BrokerNats.streamOf(topic), sequence: 1 }]);
        } finally {
          await sub.stop();
          await broker.close();
          await dropStreams([topic, `${topic}.dlq`]);
        }
      }, 30_000);
    });
  },
  120_000,
);
