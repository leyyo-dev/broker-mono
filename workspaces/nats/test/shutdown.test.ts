import { once } from 'node:events';
import { createServer, type Socket } from 'node:net';
import { strict as assert } from 'node:assert';
import { afterEach, test, vi } from 'vitest';
import { BrokerUnavailableError, brokers } from '@leyyo/broker';
import { BrokerNats } from '@leyyo/broker-nats';

afterEach(() => {
  brokers.$testReset();
});

test('[broker-t440] shutdown closes NATS while the JetStream API probe is pending', async () => {
  const request = Promise.withResolvers<Socket>();
  const sockets = new Set<Socket>();
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.once('close', () => {
      sockets.delete(socket);
    });
    socket.write(
      'INFO {"server_id":"test","version":"2.10.0","proto":1,"headers":true,"max_payload":1048576}\r\n',
    );
    let pending = '';
    socket.on('data', (data) => {
      pending += data.toString('utf8');
      const lines = pending.split('\r\n');
      pending = lines.pop() ?? '';
      for (const line of lines) {
        if (line === 'PING') {
          socket.write('PONG\r\n');
        }
        if (/^(H?PUB) \$JS\.API\.INFO /.test(line)) {
          request.resolve(socket);
        }
      }
    });
  });
  const listening = once(server, 'listening');
  server.listen(0, '127.0.0.1');
  await listening;
  const address = server.address();
  assert.ok(address !== null && typeof address !== 'string');
  const broker = BrokerNats.create('silent-jetstream')
    .configure({ servers: [`127.0.0.1:${String(address.port)}`], callTimeoutMs: 0 })
    .attach();
  const connecting = broker.connect().catch((e: unknown) => e);
  try {
    const socket = await request.promise;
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
    for (const socket of sockets) {
      socket.destroy();
    }
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
  }
});
