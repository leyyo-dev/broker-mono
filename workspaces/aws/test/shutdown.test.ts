import { once } from 'node:events';
import { createServer, type ServerResponse } from 'node:http';
import { strict as assert } from 'node:assert';
import { afterEach, test, vi } from 'vitest';
import { BrokerUnavailableError, brokers } from '@leyyo/broker';
import { BrokerAws } from '@leyyo/broker-aws';
import { sns, sqs } from '@leyyo/broker-aws/sdk';

afterEach(() => {
  vi.restoreAllMocks();
  brokers.$testReset();
});

test('[broker-t441] shutdown closes the socket and both AWS clients during ListTopics', async () => {
  const request = Promise.withResolvers<ServerResponse>();
  const server = createServer((_request, response) => {
    request.resolve(response);
  });
  const listening = once(server, 'listening');
  server.listen(0, '127.0.0.1');
  await listening;
  const address = server.address();
  assert.ok(address !== null && typeof address !== 'string');
  const snsDestroy = vi.spyOn(sns.SNSClient.prototype, 'destroy');
  const sqsDestroy = vi.spyOn(sqs.SQSClient.prototype, 'destroy');
  const broker = BrokerAws.create('pending-sns')
    .configure({
      endpoint: `http://127.0.0.1:${String(address.port)}`,
      region: 'us-east-1',
      accessKeyId: 'local',
      secretAccessKey: 'local',
      callTimeoutMs: 0,
    })
    .attach();
  const connecting = broker.connect().catch((e: unknown) => e);
  try {
    const response = await request.promise;
    await broker.close(90);
    await vi.waitFor(
      () => {
        assert.equal(response.destroyed, true);
      },
      { timeout: 500 },
    );
    assert.ok((await connecting) instanceof BrokerUnavailableError);
    assert.equal(snsDestroy.mock.calls.length, 1);
    assert.equal(sqsDestroy.mock.calls.length, 1);
    assert.equal(broker.isConnected, false);
  } finally {
    server.closeAllConnections();
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
    await connecting;
  }
});

test('[broker-t442] shutdown releases AWS clients even when a native probe ignores abort', async () => {
  const started = Promise.withResolvers<AbortSignal | undefined>();
  const gate = Promise.withResolvers<object>();
  const probeClient: {
    send(command: sns.ListTopicsCommand, options?: { abortSignal?: AbortSignal }): Promise<object>;
  } = sns.SNSClient.prototype;
  vi.spyOn(probeClient, 'send').mockImplementation((_command, options) => {
    started.resolve(options?.abortSignal);
    return gate.promise;
  });
  const snsDestroy = vi.spyOn(sns.SNSClient.prototype, 'destroy');
  const sqsDestroy = vi.spyOn(sqs.SQSClient.prototype, 'destroy');
  const broker = BrokerAws.create('pending-sdk').configure({ callTimeoutMs: 0 }).attach();
  const connecting = broker.connect().catch((e: unknown) => e);
  try {
    const signal = await started.promise;
    await broker.close(90);
    assert.equal(signal?.aborted, true);
    assert.ok((await connecting) instanceof BrokerUnavailableError);
    assert.equal(snsDestroy.mock.calls.length, 1);
    assert.equal(sqsDestroy.mock.calls.length, 1);
    gate.resolve({});
    await Promise.resolve();
    assert.equal(broker.isConnected, false);
  } finally {
    gate.resolve({});
  }
});
