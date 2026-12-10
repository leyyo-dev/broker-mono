import { EventEmitter, once } from 'node:events';
import { createServer, type Socket } from 'node:net';
import { strict as assert } from 'node:assert';
import { afterEach, test, vi } from 'vitest';
import { BrokerUnavailableError, brokers } from '@leyyo/broker';
import { BrokerRabbitmq } from '@leyyo/broker-rabbitmq';
import { Connection } from 'rabbitmq-client';

afterEach(() => {
  vi.restoreAllMocks();
  brokers.$testReset();
});

test('[broker-t438] shutdown cancels a RabbitMQ connection waiting for the AMQP handshake', async () => {
  const { broker, request, stop } = await silentBroker();
  const connecting = broker.connect().catch((e: unknown) => e);
  try {
    const socket = await request;
    await broker.close(90);
    await vi.waitFor(
      () => {
        assert.equal(socket.destroyed, true);
      },
      { timeout: 500 },
    );
    assert.ok((await connecting) instanceof BrokerUnavailableError);
    assert.equal(broker.isConnected, false);
  } finally {
    await stop();
  }
});

test('[broker-t439] shutdown destroys the RabbitMQ socket when publisher close stalls', async () => {
  vi.spyOn(Connection.prototype, 'ready', 'get').mockReturnValue(true);
  const gate = Promise.withResolvers<undefined>();
  const publisher = Object.assign(new EventEmitter(), {
    close: () => gate.promise,
    send: () => Promise.resolve(),
  });
  vi.spyOn(Connection.prototype, 'createPublisher').mockReturnValue(publisher);
  const { broker, request, stop } = await silentBroker();
  try {
    await broker.connect();
    const socket = await request;
    await broker.close(90);
    await vi.waitFor(
      () => {
        assert.equal(socket.destroyed, true);
      },
      { timeout: 500 },
    );
    assert.equal(broker.isConnected, false);
  } finally {
    gate.resolve(undefined);
    await stop();
  }
});

async function silentBroker(): Promise<{
  broker: BrokerRabbitmq;
  request: Promise<Socket>;
  stop: () => Promise<void>;
}> {
  const request = Promise.withResolvers<Socket>();
  const sockets = new Set<Socket>();
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.once('close', () => {
      sockets.delete(socket);
    });
    socket.once('data', () => {
      request.resolve(socket);
    });
  });
  const listening = once(server, 'listening');
  server.listen(0, '127.0.0.1');
  await listening;
  const address = server.address();
  assert.ok(address !== null && typeof address !== 'string');
  const broker = BrokerRabbitmq.create('no-amqp-response')
    .configure({ url: `amqp://127.0.0.1:${String(address.port)}`, callTimeoutMs: 0 })
    .native({ connectionTimeout: 2500 })
    .attach();
  return {
    broker,
    request: request.promise,
    async stop() {
      for (const socket of sockets) {
        socket.destroy();
      }
      await new Promise<void>((resolve) => {
        server.close(() => {
          resolve();
        });
      });
    },
  };
}
