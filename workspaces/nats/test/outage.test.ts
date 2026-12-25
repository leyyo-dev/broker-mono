import {
  connect as dial,
  createServer,
  type AddressInfo,
  type Server,
  type Socket,
} from 'node:net';
import { strict as assert } from 'node:assert';
import { afterEach, describe, test, vi } from 'vitest';
import { connections } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { brokers, BrokerUnavailableError } from '@leyyo/broker';
import { BrokerNats } from '@leyyo/broker-nats';
import { vitestKit } from '@leyyo/test/vitest';

// The server of the tests is shared, so it is never stopped: a proxy of the test before it is.
const servers = testTool.envOf('BROKER_NATS')['servers'];

/** A proxy before the server that can go away and come back on its port. */
class Proxy {
  private _server: Server | undefined;
  private readonly _sockets = new Set<Socket>();
  port = 0;

  constructor(private readonly _target: { readonly host: string; readonly port: number }) {}

  async up(): Promise<void> {
    const server = createServer((socket) => {
      const backend = dial(this._target.port, this._target.host);
      this._sockets.add(socket);
      socket.pipe(backend).pipe(socket);
      socket.on('error', () => backend.destroy());
      socket.on('close', () => backend.destroy());
      backend.on('error', () => socket.destroy());
      backend.on('close', () => socket.destroy());
    });
    await new Promise<void>((resolve) => server.listen(this.port, '127.0.0.1', resolve));
    this.port = (server.address() as AddressInfo).port;
    this._server = server;
  }

  down(): void {
    this._server?.close();
    for (const socket of this._sockets) {
      socket.destroy();
    }
    this._sockets.clear();
  }
}

afterEach(() => {
  connections.stop('broker');
  connections.$testReset();
  brokers.$testReset();
});

describe.skipIf(servers === undefined)('a server that goes away and comes back', () => {
  vitestKit.useRealRun({
    package: '@leyyo/broker-nats',
    target: 'NATS 2 (nats:2)',
    kind: 'container',
  });

  test('[broker-t605] marks the broker down while the client reconnects, so an optional one fails at once; up again after', async () => {
    const first = new URL(
      `nats://${(servers ?? '').split(';')[0]?.replace(/^\w+:\/\//, '') ?? ''}`,
    );
    const proxy = new Proxy({ host: first.hostname, port: Number(first.port || '4222') });
    await proxy.up();
    const name = `o${String(process.pid)}x${String(Date.now())}`;
    connections.markOptional('broker', name);
    const broker = BrokerNats.create(name)
      .configure({ servers: [`127.0.0.1:${String(proxy.port)}`] })
      .native({ reconnectTimeWait: 100 })
      .attach();
    await connections.open({
      area: 'broker',
      name,
      open: () => broker.connect(),
      probe: () => broker.ping(),
      unavailable: () => new BrokerUnavailableError({ connection: name, op: 'down' }),
    });
    try {
      const isUp = (): boolean | undefined => connections.find('broker', name)?.isUp;
      assert.equal(isUp(), true);
      proxy.down();
      await vi.waitFor(() => {
        assert.equal(isUp(), false);
      }, 2000);
      const startedAt = Date.now();
      await assert.rejects(
        broker.publish('orders.order-placed', { data: 1 }),
        BrokerUnavailableError,
      );
      assert.ok(Date.now() - startedAt < 500);
      await proxy.up();
      await vi.waitFor(() => {
        assert.equal(isUp(), true);
      }, 5000);
      await broker.ping();
    } finally {
      await broker.close();
      proxy.down();
    }
  }, 20_000);
});
