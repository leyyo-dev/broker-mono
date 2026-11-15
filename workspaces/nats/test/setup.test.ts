import { afterEach, describe, expect, it, vi } from 'vitest';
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
import { ClosedConnectionError } from '@nats-io/transport-node';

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

describe('[3.6] progress signals', () => {
  it('[3.6.1] a progress signal on a closed connection stops the signals instead of escaping the timer', async () => {
    vi.useFakeTimers();
    try {
      const broker = BrokerNats.create('closing')
        .configure({ servers: ['localhost:1'] })
        .attach();
      let signals = 0;
      // Stands in for a JsMsg whose connection closed while the handler runs.
      const message = {
        headers: undefined,
        seq: 1,
        info: { stream: 'orders', streamSequence: 1 },
        string: () => '{}',
        working: () => {
          signals++;
          throw new ClosedConnectionError();
        },
        ack: () => undefined,
        nak: () => undefined,
      };
      let release = (): void => undefined;
      const handled = new Promise<void>((r) => {
        release = r;
      });
      const handleOne = (
        broker as unknown as {
          _handleOne(
            topic: string,
            message: unknown,
            options: { group: string; onMessage: () => Promise<void> },
            ackWaitMs: number,
          ): Promise<void>;
        }
      )._handleOne.bind(broker);
      const done = handleOne('orders', message, { group: 'g', onMessage: () => handled }, 2000);
      await vi.advanceTimersByTimeAsync(5000);
      release();
      await done;
      expect(signals).toBe(1);
    } finally {
      vi.useRealTimers();
    }
  });
});

describe('[3.7] stream limits', () => {
  /** A broker whose JetStream manager is a fake that records the streams added and updated. */
  function fakeStreams(options: Record<string, unknown> = {}): {
    readonly broker: BrokerNats;
    readonly added: Record<string, unknown>[];
    readonly updated: [string, Record<string, unknown>][];
    readonly existing: Set<string>;
  } {
    const broker = BrokerNats.create(`limits${String(Math.random()).slice(2, 8)}`)
      .configure({ servers: ['localhost:1'], ...options })
      .attach();
    const added: Record<string, unknown>[] = [];
    const updated: [string, Record<string, unknown>][] = [];
    const existing = new Set<string>();
    (broker as unknown as { _connected: unknown })._connected = {
      jsm: {
        streams: {
          add: (settings: Record<string, unknown>) => {
            added.push(settings);
            return existing.has(settings['name'] as string)
              ? Promise.reject(
                  new Error('stream name already in use with a different configuration'),
                )
              : Promise.resolve({});
          },
          update: (name: string, settings: Record<string, unknown>) => {
            updated.push([name, settings]);
            return Promise.resolve({});
          },
        },
      },
    };
    return { broker, added, updated, existing };
  }

  /** Calls the protected `createTopics` of the broker. */
  function create(broker: BrokerNats, topics: string[]): Promise<void> {
    return (
      broker as unknown as { createTopics(t: readonly string[]): Promise<void> }
    ).createTopics(topics);
  }

  const DAY_NS = 24 * 3600 * 1e9;

  it('[3.7.1] the streams of the application keep 7 days, their dead letters 14, by default', async () => {
    const { broker, added, updated } = fakeStreams();
    await create(broker, ['orders.order-placed', 'orders.order-placed.dlq']);
    expect(added.map((s) => [s['name'], s['max_age'], s['max_bytes']])).toEqual([
      ['orders_order-placed', 7 * DAY_NS, undefined],
      ['orders_order-placed_dlq', 14 * DAY_NS, undefined],
    ]);
    expect(updated).toEqual([]);
  });

  it('[3.7.2] streamMaxAgeMs, dlqMaxAgeMs and streamMaxBytes are set, also on a stream made before', async () => {
    const { broker, updated, existing } = fakeStreams({
      streamMaxAgeMs: 3600_000,
      dlqMaxAgeMs: 2 * 3600_000,
      streamMaxBytes: 1_073_741_824,
    });
    existing.add('orders_order-placed');
    existing.add('orders_order-placed_dlq');
    await create(broker, ['orders.order-placed', 'orders.order-placed.dlq', 'leyyo.sql.opened']);
    expect(updated).toEqual([
      ['orders_order-placed', { max_age: 3600 * 1e9, max_bytes: 1_073_741_824 }],
      ['orders_order-placed_dlq', { max_age: 2 * 3600 * 1e9, max_bytes: 1_073_741_824 }],
    ]);
  });

  it('[3.7.3] stream limits out of their range are developer errors', async () => {
    for (const options of [{ streamMaxAgeMs: 0 }, { dlqMaxAgeMs: 1.5 }, { streamMaxBytes: 1024 }]) {
      const { broker } = fakeStreams(options);
      await expect(create(broker, ['orders.order-placed'])).rejects.toMatchObject({
        code: 'leyyo.broker.nats.invalid-stream-limits',
      });
    }
  });
});
