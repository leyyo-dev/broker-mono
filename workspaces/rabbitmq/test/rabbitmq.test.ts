import { describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { systemInfo } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { BrokerUnavailableError } from '@leyyo/broker';
import { brokerSuite } from '@leyyo/broker-testing';
import { BrokerRabbitmq } from '@leyyo/broker-rabbitmq';
import { Connection } from 'rabbitmq-client';
import { vitestKit } from '@leyyo/test/vitest';

// Runs against a real server when BROKER_RABBITMQ_URL is set (locally `ly-rabbitmq`, the URL of its
// Env block in the leyyo catalog, leyyo/docker-compose); skipped otherwise. Every run uses exchanges and queues of its own
// and deletes them at the end.
const url = testTool.envOf('BROKER_RABBITMQ')['url'];
// The management API of the same server (`http://127.0.0.1:45672` for `ly-rabbitmq`), with the user
// of the URL above; a test key only, no option of the driver. The test that closes connections on
// the server is skipped without it: the port is not derivable from the AMQP URL.
const managementUrl = testTool.envOf('BROKER_RABBITMQ')['managementUrl'];

describe.skipIf(url === undefined)(
  'rabbitmq',
  () => {
    vitestKit.useRealRun({
      package: '@leyyo/broker-rabbitmq',
      target: 'RabbitMQ 4 (rabbitmq:4-management)',
      kind: 'container',
    });
    brokerSuite(
      2,
      async (prefix) => {
        const broker = BrokerRabbitmq.create(prefix)
          .configure({ url: url ?? '' })
          .attach();
        await broker.connect();
        return {
          broker,
          readsLag: true,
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

describe.skipIf(url === undefined)('the channel of running messages', () => {
  vitestKit.useRealRun({
    package: '@leyyo/broker-rabbitmq',
    target: 'RabbitMQ 4 (rabbitmq:4-management)',
    kind: 'container',
  });
  /**
   * Closes the client connections of the broker on the server, through the management API: those
   * whose name (`<service>.<broker>`) ends with `.<broker>`.
   */
  const closeOnServer = async (broker: string): Promise<number> => {
    const given = new URL(url ?? '');
    const api = `${(managementUrl ?? '').replace(/\/+$/, '')}/api`;
    const auth = `Basic ${Buffer.from(`${decodeURIComponent(given.username)}:${decodeURIComponent(given.password)}`).toString('base64')}`;
    // The management API lists a new connection only after its next statistics round (~5 s).
    for (let round = 0; round < 30; round++) {
      const listed = (await (
        await fetch(`${api}/connections`, { headers: { authorization: auth } })
      ).json()) as { name: string; client_properties?: { connection_name?: string } }[];
      const ours = listed.filter(
        (c) => c.client_properties?.connection_name?.endsWith(`.${broker}`) === true,
      );
      if (ours.length > 0) {
        for (const c of ours) {
          await fetch(`${api}/connections/${encodeURIComponent(c.name)}`, {
            method: 'DELETE',
            headers: { authorization: auth },
          });
        }
        return ours.length;
      }
      await testTool.settle(500);
    }
    return 0;
  };

  test.skipIf(managementUrl === undefined)(
    '[broker-t245] a connection the server closes under a running handler stops it; the message comes again',
    async () => {
      const prefix = `l${String(process.pid)}x${String(Date.now())}`;
      const broker = BrokerRabbitmq.create(prefix)
        .configure({ url: url ?? '' })
        .attach();
      await broker.connect();
      const topic = `${prefix}.order-placed`;
      const reasons: unknown[] = [];
      let deliveries = 0;
      const subscription = await broker.subscribe<number>({
        topics: topic,
        // Its own group: a queue left by an aborted run never hands this run an old message.
        purpose: prefix,
        handler: (m) => {
          deliveries++;
          if (deliveries > 1) {
            return Promise.resolve();
          }
          return new Promise<void>((_resolve, reject) => {
            m.signal.addEventListener('abort', () => {
              reasons.push(m.signal.reason as unknown);
              reject(m.signal.reason as Error);
            });
          });
        },
      });
      try {
        await broker.publish(topic, { data: 1 });
        await vi.waitFor(() => {
          assert.equal(deliveries, 1);
        }, 10_000);
        assert.ok((await closeOnServer(prefix)) > 0);
        await vi.waitFor(() => {
          assert.equal(reasons.length, 1);
        }, 10_000);
        assert.ok(reasons[0] instanceof BrokerUnavailableError);
        // Given back by the server: the client consumes again once it reconnected.
        await vi.waitFor(() => {
          assert.equal(deliveries, 2);
        }, 20_000);
      } finally {
        await subscription.stop();
        await broker.close();
        const client = new Connection(url ?? '');
        await client.onConnect(10_000);
        await client.queueDelete({ queue: `${systemInfo.serviceName ?? 'service'}.${prefix}` });
        await client.queueDelete({ queue: `${topic}.dlq` });
        await client.exchangeDelete({ exchange: topic });
        await client.exchangeDelete({ exchange: `${topic}.dlq` });
        await client.close();
      }
    },
    60_000,
  );
});
