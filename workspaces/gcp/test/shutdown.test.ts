import { once } from 'node:events';
import { createServer, type Http2Stream, type ServerHttp2Session } from 'node:http2';
import { strict as assert } from 'node:assert';
import { afterEach, test, vi } from 'vitest';
import { PubSub } from '@google-cloud/pubsub';
import { BrokerUnavailableError, brokers } from '@leyyo/broker';
import { BrokerGcp } from '@leyyo/broker-gcp';

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
  brokers.$testReset();
});

test('[broker-t445] shutdown cancels the real gRPC ListTopics stream', async () => {
  vi.stubEnv('METADATA_SERVER_DETECTION', 'none');
  const request = Promise.withResolvers<{ stream: Http2Stream; path: string }>();
  const sessions = new Set<ServerHttp2Session>();
  const server = createServer();
  server.on('session', (session) => {
    sessions.add(session);
    session.once('close', () => {
      sessions.delete(session);
    });
  });
  server.on('stream', (stream, headers) => {
    request.resolve({ stream, path: String(headers[':path']) });
  });
  const listening = once(server, 'listening');
  server.listen(0, '127.0.0.1');
  await listening;
  const address = server.address();
  assert.ok(address !== null && typeof address !== 'string');
  const broker = BrokerGcp.create()
    .configure({
      projectId: 'local',
      emulatorHost: `127.0.0.1:${String(address.port)}`,
      callTimeoutMs: 0,
    })
    .attach();
  const connecting = broker.connect().catch((e: unknown) => e);
  try {
    const { path, stream } = await request.promise;
    assert.match(path, /\/ListTopics$/);
    await broker.close(90);
    await vi.waitFor(
      () => {
        assert.equal(stream.closed, true);
      },
      { timeout: 500 },
    );
    assert.ok((await connecting) instanceof BrokerUnavailableError);
    assert.equal(broker.isConnected, false);
  } finally {
    for (const session of sessions) {
      session.destroy();
    }
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
  }
});

test('[broker-t446] a stalled publisher flush does not prevent GCP client close', async () => {
  vi.spyOn(PubSub.prototype, 'getTopics').mockResolvedValue([[]] as never);
  const close = vi.spyOn(PubSub.prototype, 'close').mockResolvedValue(undefined);
  const broker = BrokerGcp.create().configure({ projectId: 'local', callTimeoutMs: 0 }).attach();
  await broker.connect();
  const native = broker.native;
  const gate = Promise.withResolvers<undefined>();
  const topics = (broker as unknown as { _topics: Map<string, { flush: () => Promise<void> }> })
    ._topics;
  topics.set('stalled', { flush: () => gate.promise });
  try {
    await broker.close(90);
    assert.deepEqual(close.mock.contexts, [native]);
    assert.equal(broker.isConnected, false);
  } finally {
    gate.resolve(undefined);
  }
});
