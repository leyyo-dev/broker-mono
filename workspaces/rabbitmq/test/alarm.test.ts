import { once } from 'node:events';
import { createServer, type Socket } from 'node:net';
import { strict as assert } from 'node:assert';
import { afterEach, describe, test, vi } from 'vitest';
import { connections, systemInfo } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { brokers, BrokerTimeoutError, BrokerUnavailableError } from '@leyyo/broker';
import { BrokerRabbitmq } from '@leyyo/broker-rabbitmq';
import { vitestKit } from '@leyyo/test/vitest';
import { Connection, ConsumerStatus } from 'rabbitmq-client';

// An alarm of the server (memory, disk): it blocks every connection that publishes. The server of
// the tests is shared, so its alarm is never set: the client gets the server's frame instead.
const url = testTool.envOf('BROKER_RABBITMQ')['url'];

afterEach(() => {
  vi.restoreAllMocks();
  connections.stop('broker');
  brokers.$testReset();
});

/** What the client does on `connection.blocked` and `connection.unblocked` of the server. */
interface Blockable {
  readonly _socket: Socket;
}
function block(connection: Connection): void {
  (connection as unknown as Blockable)._socket.cork();
  connection.emit('connection.blocked', 'low on memory');
}
function unblock(connection: Connection): void {
  (connection as unknown as Blockable)._socket.uncork();
  connection.emit('connection.unblocked');
}

/** The connection a broker publishes on, seen when it makes its publisher. */
function publishingConnection(): () => Connection {
  const create = vi.spyOn(Connection.prototype, 'createPublisher');
  return () => {
    const connection = create.mock.contexts[0] as Connection | undefined;
    assert.ok(connection !== undefined);
    return connection;
  };
}

describe.skipIf(url === undefined)('an alarm of a real server', () => {
  vitestKit.useRealRun({
    package: '@leyyo/broker-rabbitmq',
    target: 'RabbitMQ 4 (rabbitmq:4-management)',
    kind: 'container',
  });

  test('[broker-t598] a blocked publisher fails at once and sends nothing later; its broker goes on consuming', async () => {
    const publishing = publishingConnection();
    const prefix = `a${String(process.pid)}x${String(Date.now())}`;
    const topic = `${prefix}.order-placed`;
    const broker = BrokerRabbitmq.create(prefix)
      .configure({ url: url ?? '', callTimeoutMs: 3000 })
      .attach();
    const other = BrokerRabbitmq.create(`${prefix}-other`)
      .configure({ url: url ?? '' })
      .attach();
    await broker.connect();
    const blocked = publishing();
    await other.connect();
    const seen: string[] = [];
    const subscription = await broker.subscribe<string>({
      topics: topic,
      purpose: prefix,
      handler: (m) => {
        seen.push(m.data);
        return Promise.resolve();
      },
    });
    try {
      await broker.publish(topic, { data: 'before' });
      block(blocked);
      const startedAt = Date.now();
      await assert.rejects(broker.publish(topic, { data: 'refused' }), BrokerUnavailableError);
      assert.ok(Date.now() - startedAt < 1000);
      await assert.rejects(broker.ping(), BrokerUnavailableError);
      await other.publish(topic, { data: 'meanwhile' });
      await vi.waitFor(() => {
        testMatch.same(seen, ['before', 'meanwhile']);
      }, 5000);
      unblock(blocked);
      await broker.ping();
      await broker.publish(topic, { data: 'after' });
      await vi.waitFor(() => {
        testMatch.same(seen, ['before', 'meanwhile', 'after']);
      }, 5000);
    } finally {
      unblock(blocked);
      await subscription.stop();
      const { native } = other;
      await native.queueDelete({ queue: `${systemInfo.serviceName ?? 'service'}.${prefix}` });
      await native.queueDelete({ queue: `${topic}.dlq` });
      await native.exchangeDelete({ exchange: topic });
      await native.exchangeDelete({ exchange: `${topic}.dlq` });
      await Promise.all([broker.close(), other.close()]);
    }
  }, 40_000);
});

describe('an alarm without a server', () => {
  /** A broker whose two connections reach a server that never answers, taken as ready. */
  async function silentBroker(options: { deliveryLimit?: number } = {}): Promise<{
    readonly broker: BrokerRabbitmq;
    readonly publishing: Connection;
    readonly sent: Record<string, unknown>[];
    readonly sockets: Set<Socket>;
    /** What the publisher answers; a confirm at once by default. */
    confirm: () => Promise<void>;
    readonly stop: () => Promise<void>;
  }> {
    const sockets = new Set<Socket>();
    const server = createServer((socket) => {
      sockets.add(socket);
      socket.on('error', () => undefined);
      socket.resume();
      socket.once('close', () => {
        sockets.delete(socket);
      });
    });
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const address = server.address();
    assert.ok(address !== null && typeof address !== 'string');
    vi.spyOn(Connection.prototype, 'ready', 'get').mockReturnValue(true);
    const publishing = publishingConnection();
    const broker = BrokerRabbitmq.create(`silent${String(address.port)}`)
      .configure({ url: `amqp://127.0.0.1:${String(address.port)}`, ...options })
      .native({ connectionTimeout: 300 })
      .attach();
    await broker.connect();
    const sent: Record<string, unknown>[] = [];
    const held = {
      broker,
      publishing: publishing(),
      sent,
      sockets,
      confirm: () => Promise.resolve(),
      stop: async () => {
        await broker.close(90);
        for (const socket of sockets) {
          socket.destroy();
        }
        server.close();
      },
    };
    const connected = (
      broker as unknown as { _connected: { publisher: { send: unknown; close: unknown } } }
    )._connected;
    connected.publisher.send = (envelope: Record<string, unknown>) => {
      sent.push(envelope);
      return held.confirm();
    };
    connected.publisher.close = () => Promise.resolve();
    return held;
  }

  const send = (broker: BrokerRabbitmq, topic: string): Promise<void> =>
    (broker as unknown as { send(t: string, m: object[]): Promise<void> }).send(topic, [
      { value: '{}', headers: {} },
    ]);

  /** Hands over the last delivery of a message whose handler fails. */
  function lastDelivery(broker: BrokerRabbitmq, stopped: AbortSignal): Promise<unknown> {
    return (
      broker as unknown as { _handleMessage(...args: unknown[]): Promise<unknown> }
    )._handleMessage(
      'orders-service.billing',
      {
        exchange: 'orders.order-placed',
        rawBody: Buffer.from('{}'),
        headers: { 'x-delivery-count': 1 },
      },
      { group: 'orders-service.billing', onMessage: () => Promise.reject(new Error('failing')) },
      { lost: new AbortController().signal, stopped, end: () => undefined },
    );
  }

  test('[broker-t599] a publish already written when the alarm begins fails within the connect timeout', async () => {
    const held = await silentBroker();
    try {
      held.confirm = () => new Promise<void>(() => undefined);
      const publishing = send(held.broker, 'orders.order-placed');
      const startedAt = Date.now();
      block(held.publishing);
      await assert.rejects(publishing, BrokerTimeoutError);
      assert.ok(Date.now() - startedAt < 2000);
    } finally {
      await held.stop();
    }
  });

  test('[broker-t600] a dead letter waits for a short alarm; past the connect timeout it fails unsent', async () => {
    const held = await silentBroker();
    try {
      block(held.publishing);
      const short = send(held.broker, 'orders.order-placed.dlq');
      await testTool.settle(50);
      testMatch.same(held.sent, []);
      unblock(held.publishing);
      await short;
      assert.equal(held.sent.length, 1);
      block(held.publishing);
      await assert.rejects(send(held.broker, 'orders.order-placed.dlq'), BrokerUnavailableError);
      assert.equal(held.sent.length, 1);
    } finally {
      await held.stop();
    }
  });

  test('[broker-t601] the dead letter of a last delivery waits the whole alarm out, until its consumer stops', async () => {
    const held = await silentBroker({ deliveryLimit: 2 });
    try {
      block(held.publishing);
      const kept = lastDelivery(held.broker, new AbortController().signal);
      // Longer than the connect timeout of 300 ms: giving up would make the queue drop it.
      await testTool.settle(600);
      testMatch.same(held.sent, []);
      unblock(held.publishing);
      assert.equal(await kept, ConsumerStatus.ACK);
      assert.equal(held.sent[0]?.['exchange'], 'orders.order-placed.dlq');
      block(held.publishing);
      const stopping = new AbortController();
      const stopped = lastDelivery(held.broker, stopping.signal);
      stopping.abort();
      await assert.rejects(stopped, { message: /failing/ });
      assert.equal(held.sent.length, 1);
    } finally {
      await held.stop();
    }
  });

  test('[broker-t602] both connections open and close together, and each reports its loss, its alarm and its return', async () => {
    const held = await silentBroker();
    try {
      await vi.waitFor(() => {
        assert.equal(held.sockets.size, 2);
      });
      const { name } = held.broker;
      connections.markOptional('broker', name);
      const state = connections.register({
        area: 'broker',
        name,
        open: () => Promise.resolve(),
        probe: () => Promise.reject(new BrokerUnavailableError({ connection: name, op: 'ping' })),
        unavailable: () => new BrokerUnavailableError({ connection: name, op: 'ping' }),
      });
      for (const connection of [held.broker.native, held.publishing]) {
        connection.emit('error', new Error('connection reset'));
        assert.equal(state.isUp, false);
        connection.emit('connection');
        assert.equal(state.isUp, true);
      }
      block(held.publishing);
      assert.equal(state.isUp, false);
      // A lost connection is replaced: the alarm of the old one ends without 'unblocked'.
      held.publishing.emit('connection');
      assert.equal(state.isUp, true);
      await send(held.broker, 'orders.order-placed');
    } finally {
      await held.stop();
    }
    await vi.waitFor(() => {
      assert.equal(held.sockets.size, 0);
    });
  });
});
