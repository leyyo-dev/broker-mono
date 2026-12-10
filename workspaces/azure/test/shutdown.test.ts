import { strict as assert } from 'node:assert';
import { afterEach, test, vi } from 'vitest';
import { ServiceBusAdministrationClient, ServiceBusClient } from '@azure/service-bus';
import { BrokerUnavailableError, brokers } from '@leyyo/broker';
import { BrokerAzure } from '@leyyo/broker-azure';

afterEach(() => {
  vi.restoreAllMocks();
  brokers.$testReset();
});

const create = (): BrokerAzure =>
  BrokerAzure.create()
    .configure({
      connectionString:
        'Endpoint=sb://acme.servicebus.windows.net/;SharedAccessKeyName=k;SharedAccessKey=s',
      callTimeoutMs: 0,
    })
    .attach();

test('[broker-t443] Service Bus shutdown cancels the opening admin probe and closes the candidate', async () => {
  const started = Promise.withResolvers<AbortSignal | undefined>();
  const gate = Promise.withResolvers<boolean>();
  vi.spyOn(ServiceBusAdministrationClient.prototype, 'topicExists').mockImplementation(
    (_topic, options) => {
      started.resolve(options?.abortSignal as AbortSignal | undefined);
      return gate.promise;
    },
  );
  const close = vi.spyOn(ServiceBusClient.prototype, 'close').mockResolvedValue(undefined);
  const broker = create();
  const connecting = broker.connect().catch((e: unknown) => e);
  try {
    const signal = await started.promise;
    await broker.close(90);
    assert.equal(signal?.aborted, true);
    assert.ok((await connecting) instanceof BrokerUnavailableError);
    assert.equal(close.mock.calls.length, 1);
    gate.resolve(true);
    await Promise.resolve();
    assert.equal(broker.isConnected, false);
  } finally {
    gate.resolve(true);
  }
});

test('[broker-t444] Service Bus namespace close begins even if a cached sender never closes', async () => {
  vi.spyOn(ServiceBusAdministrationClient.prototype, 'topicExists').mockResolvedValue(true);
  const close = vi.spyOn(ServiceBusClient.prototype, 'close').mockResolvedValue(undefined);
  const broker = create();
  await broker.connect();
  const gate = Promise.withResolvers<undefined>();
  const cache = (broker as unknown as { _senders: Map<string, { close: () => Promise<void> }> })
    ._senders;
  cache.set('stalled', { close: () => gate.promise });
  try {
    await broker.close(90);
    assert.equal(close.mock.calls.length, 1);
    assert.equal(broker.isConnected, false);
  } finally {
    gate.resolve(undefined);
  }
});
