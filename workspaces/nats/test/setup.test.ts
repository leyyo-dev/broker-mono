import { afterEach, describe, expect, it } from 'vitest';
import {
  asl,
  config,
  ConfigLoadError,
  DeveloperError,
  envSource,
  registry,
  Sealed,
  stereotypes,
} from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { brokers } from '@leyyo/broker';
import { BROKER_NATS_CONFIG, BrokerNats, BrokerNatsConfig, natsCall } from '@leyyo/broker-nats';

afterEach(() => {
  brokers.$testReset();
  config.$testReset();
});

describe('[3.1] setup without a server', () => {
  it('[3.1.1] the connection does not exist before connecting', () => {
    const broker = BrokerNats.create('early')
      .configure({ servers: ['localhost:1'] })
      .attach();
    expect(broker.isConnected).toBe(false);
    expect(() => broker.native).toThrow(
      expect.objectContaining({ code: 'leyyo.broker.not-open' }) as DeveloperError,
    );
  });

  it('[3.1.2] connecting without the servers of the config fails on the config', async () => {
    config.load({ sources: [testTool.source()] });
    const broker = BrokerNats.create('none').configure(BROKER_NATS_CONFIG).attach();
    await expect(broker.connect()).rejects.toBeInstanceOf(ConfigLoadError);
  });

  it('[3.1.3] a stream is named after its topic, without dots', () => {
    expect(BrokerNats.streamOf('orders.order-created.dlq')).toBe('orders_order-created_dlq');
  });
});

describe('[3.2] stereotype', () => {
  it('[3.2.1] an attached NATS broker is a `broker:nats`', () => {
    const broker = BrokerNats.create('typed')
      .configure({ servers: ['localhost:1'] })
      .attach();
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

describe('[3.4] config', () => {
  it('[3.4.1] the main broker reads BROKER_NATS_*, another name its own keys', () => {
    process.env['BROKER_NATS_SERVERS'] = 'a:1;b:2';
    process.env['BROKER_NATS_EVENTS_SERVERS'] = 'c:3';
    process.env['BROKER_NATS_EVENTS_ACK_WAIT_MS'] = '5000';
    try {
      const main = BrokerNats.create().configure(BROKER_NATS_CONFIG).attach();
      const events = BrokerNats.create('events').configure(BROKER_NATS_CONFIG).attach();
      config.load({ sources: [envSource()] });
      expect(main.$leyyo.options().servers).toEqual(['a:1', 'b:2']);
      expect(events.$leyyo.options()).toMatchObject({ servers: ['c:3'], ackWaitMs: 5000 });
    } finally {
      delete process.env['BROKER_NATS_SERVERS'];
      delete process.env['BROKER_NATS_EVENTS_SERVERS'];
      delete process.env['BROKER_NATS_EVENTS_ACK_WAIT_MS'];
    }
  });

  it('[3.4.2] an empty list of servers is a developer error', async () => {
    const broker = BrokerNats.create('empty').configure({ servers: [] }).attach();
    await expect(broker.connect()).rejects.toMatchObject({
      code: 'leyyo.broker.nats.missing-servers',
    });
  });
});

describe('[3.5] sealed fields', () => {
  it('[3.5.1] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
    const sealed = registry
      .decoratorsOf(BrokerNatsConfig, { def: registry.get(Sealed) })
      .map((e) => e.member)
      .sort();
    expect(sealed).toEqual(['password', 'servers', 'token', 'user']);
  });
});
