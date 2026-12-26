import { describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { brokerSuite } from '@leyyo/broker-testing';
import { BrokerNats, natsCall } from '@leyyo/broker-nats';
import { jetstreamManager } from '@nats-io/jetstream';
import { connect } from '@nats-io/transport-node';
import { vitestKit } from '@leyyo/test/vitest';

// Runs against a real server with JetStream when BROKER_NATS_SERVERS is set (locally `ly-nats`,
// `127.0.0.1:44222`); skipped otherwise. Every run uses streams of its own and deletes them (with
// their consumers).
const servers = testTool.envOf('BROKER_NATS')['servers'];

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
  'nats',
  () => {
    vitestKit.useRealRun({
      package: '@leyyo/broker-nats',
      target: 'NATS 2 (nats:2)',
      kind: 'container',
    });
    brokerSuite(
      2,
      async (prefix) => {
        const broker = BrokerNats.create(prefix)
          .configure({ servers: (servers ?? '').split(';') })
          .attach();
        await broker.connect();
        // The suite closes the broker first, so the cleanup connects on its own.
        return { broker, readsLag: true, dispose: (topics) => dropStreams(topics) };
      },
      15_000,
    );

    describe('nats call fields', () => {
      test('[broker-t221] a received message has its stream and sequence in the context', async () => {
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
            await testTool.settle(50);
          }
          testMatch.same(seen, [{ stream: BrokerNats.streamOf(topic), sequence: 1 }]);
        } finally {
          await sub.stop();
          await broker.close();
          await dropStreams([topic, `${topic}.dlq`]);
        }
      }, 30_000);
    });

    test('[broker-t421] a prepared consumer pulls only after activation succeeds', async () => {
      const prefix = 'activate' + String(process.pid) + 'x' + String(Date.now());
      const topic = prefix + '.work';
      const broker = BrokerNats.create(prefix)
        .configure({ servers: (servers ?? '').split(';') })
        .attach();
      await broker.connect();
      const inspector = await connect({ servers: (servers ?? '').split(';') });
      const manager = await jetstreamManager(inspector);
      const rejected = Promise.withResolvers<boolean>();
      const approved = Promise.withResolvers<boolean>();
      const received: unknown[] = [];
      const options = {
        topics: topic,
        purpose: 'activation',
        fromBeginning: true,
        handler: (message: { data: unknown }) => {
          received.push(message.data);
          return Promise.resolve();
        },
      };
      try {
        const first = await broker.subscribe({ ...options, activationOutcome: rejected.promise });
        await broker.publish(topic, { data: 1 });
        const stream = BrokerNats.streamOf(topic);
        const [prepared] = await manager.consumers.list(stream).next();
        assert.equal(prepared?.delivered.stream_seq, 0);
        // Rollback can stop a prepared consumer without waiting for admission.
        await first.stop();
        rejected.resolve(false);
        const second = await broker.subscribe({ ...options, activationOutcome: approved.promise });
        approved.resolve(true);
        await vi.waitFor(() => {
          assert.deepEqual(received, [1]);
        });
        await second.stop();
      } finally {
        rejected.resolve(false);
        approved.resolve(false);
        await inspector.close();
        await broker.close();
        await dropStreams([topic, topic + '.dlq']);
      }
    });

    describe('connection', () => {
      test('[broker-t222] the client reconnects without end, and a connection that closed is opened again with its consumers', async () => {
        const prefix = `r${String(process.pid)}x${String(Date.now())}`;
        const topic = `${prefix}.order-placed`;
        const broker = BrokerNats.create(prefix)
          .configure({ servers: (servers ?? '').split(';') })
          .attach();
        await broker.connect();
        const first = broker.native;
        assert.equal(
          (first as unknown as { options: { maxReconnectAttempts?: number } }).options
            .maxReconnectAttempts,
          -1,
        );
        const got: unknown[] = [];
        const sub = await broker.subscribe({
          topics: topic,
          purpose: `${prefix}-reconnect`,
          handler: (m) => {
            got.push(m.data);
            return Promise.resolve();
          },
        });
        try {
          // The connection closes for good, as when the server refuses its credentials.
          await first.close();
          assert.equal(broker.isConnected, false);
          await vi.waitFor(
            () => {
              assert.equal(broker.isConnected, true);
            },
            { timeout: 10_000, interval: 50 },
          );
          assert.notEqual(broker.native, first);
          await vi.waitFor(
            async () => {
              await broker.publish(topic, { data: got.length });
              assert.ok(got.length > 0);
            },
            { timeout: 15_000, interval: 500 },
          );
        } finally {
          await sub.stop();
          await broker.close();
          await dropStreams([topic, `${topic}.dlq`]);
        }
      }, 40_000);

      test('[broker-t223] the streams of Leyyo keep a day, their answers an hour, the application 7 days', async () => {
        assert.equal(BrokerNats.maxAgeOf('orders.order-placed'), 7 * 24 * 3600_000);
        assert.equal(BrokerNats.maxAgeOf('leyyo.sql.opened'), 24 * 3600_000);
        assert.equal(BrokerNats.maxAgeOf('leyyo.scheduler.jobs.reply'), 3600_000);
        // A put command carries data that may be nowhere else: kept as the application's topics.
        assert.equal(BrokerNats.maxAgeOf('leyyo.i18n.put-resource'), 7 * 24 * 3600_000);
        assert.equal(BrokerNats.maxAgeOf('leyyo.i18n.put-resource.dlq'), 14 * 24 * 3600_000);
        const prefix = `a${String(process.pid)}x${String(Date.now())}`;
        const broker = BrokerNats.create(prefix)
          .configure({ servers: (servers ?? '').split(';') })
          .attach();
        await broker.connect();
        const reply = `leyyo.${prefix}.reply`;
        const client = await connect({ servers: (servers ?? '').split(';') });
        const jsm = await jetstreamManager(client);
        try {
          // A stream made before the limit gets it.
          await jsm.streams.add({ name: BrokerNats.streamOf(reply), subjects: [reply] });
          await broker.$leyyo.publish(reply, { data: 1 });
          const info = await jsm.streams.info(BrokerNats.streamOf(reply));
          assert.equal(info.config.max_age, 3600 * 1e9);
        } finally {
          await broker.close();
          await jsm.streams.delete(BrokerNats.streamOf(reply)).catch(() => false);
          await client.close();
        }
      }, 30_000);
    });
  },
  120_000,
);
