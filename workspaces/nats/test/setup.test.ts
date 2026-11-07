import { afterEach, describe, expect, it } from 'vitest';
import { asl, config, DeveloperError, stereotypes } from '@leyyo/core';
import { brokers } from '@leyyo/broker';
import { NatsBroker, natsCall } from '@leyyo/broker-nats';

afterEach(() => {
  brokers.$testReset();
  config.$testReset();
});

describe('[3.1] setup without a server', () => {
  it('[3.1.1] the connection does not exist before connecting', () => {
    const broker = NatsBroker.create('early').attach();
    expect(broker.isConnected).toBe(false);
    expect(() => broker.native).toThrow(DeveloperError);
  });

  it('[3.1.2] connecting without servers is a developer error', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const error = await NatsBroker.create('none')
      .attach()
      .connect()
      .then(
        () => undefined,
        (e: unknown) => e,
      );
    expect((error as DeveloperError).code).toBe('leyyo.broker.nats.missing-servers');
  });

  it('[3.1.3] a stream is named after its topic, without dots', () => {
    expect(NatsBroker.streamOf('orders.order-created.dlq')).toBe('orders_order-created_dlq');
  });
});

describe('[3.2] stereotype', () => {
  it('[3.2.1] an attached NATS broker is a `broker:nats`', () => {
    const broker = NatsBroker.create('typed').attach();
    expect(stereotypes.of(broker)?.kind).toBe('broker');
    expect(stereotypes.of(broker)?.sub).toBe('nats');
  });
});

describe('[3.3] call fields', () => {
  it('[3.3.1] natsCall holds the stream and the sequence of an event', async () => {
    await asl.$test({ kind: 'event' }, () => {
      natsCall.setAll({ stream: 'orders_order-created', sequence: 7 });
      expect([natsCall.stream, natsCall.sequence]).toEqual(['orders_order-created', 7]);
      return Promise.resolve();
    });
  });

  it('[3.3.2] natsCall is only for event contexts', async () => {
    await asl.$test({ kind: 'http' }, () => {
      expect(() => {
        natsCall.setAll({ stream: 's', sequence: 1 });
      }).toThrow(DeveloperError);
      return Promise.resolve();
    });
  });
});
