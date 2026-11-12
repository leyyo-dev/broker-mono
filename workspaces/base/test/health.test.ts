import { afterEach, describe, expect, it, vi } from 'vitest';
import { config, connections, tasks } from '@leyyo/core';
import '@leyyo/app-infra';
import { health } from '@leyyo/app-infra';
import {
  BrokerHost,
  BrokerSetup,
  BrokerUnavailableError,
  brokers,
  Listener,
  listeners,
  OnEvent,
  Producer,
  Publish,
  published,
} from '@leyyo/broker';
import { BrokerMemory, type BrokerMemoryOptions } from '@leyyo/broker/testing';

/** A memory broker whose open fails while `failOpen` is set. */
class FlakyBroker extends BrokerMemory {
  failOpen: Error | undefined;

  /** The setup of a flaky broker. */
  static flaky(name: string): BrokerSetup<FlakyBroker, BrokerMemoryOptions> {
    return new BrokerSetup<FlakyBroker, BrokerMemoryOptions>(
      name,
      (settings, n) => new FlakyBroker(n, settings),
      undefined,
    );
  }

  protected override open(): Promise<void> {
    return this.failOpen === undefined ? super.open() : Promise.reject(this.failOpen);
  }
}

afterEach(async () => {
  vi.useRealTimers();
  await listeners.stop();
  connections.$testReset();
  listeners.$testReset();
  brokers.$testReset();
  health.$testReset();
  config.$testReset();
});

describe('[7.1] health checks', () => {
  it('[7.1.1] every broker gets a non-critical check once @leyyo/app-infra is loaded', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const main = BrokerMemory.create('main').configure({}).attach();
    const host = new BrokerHost();
    await host.connect();
    expect((await health.check()).components['broker-main']).toMatchObject({
      status: 'UP',
      critical: false,
    });
    await main.close();
    await host.close();
  });

  it('[7.1.2] a required broker that cannot open stops the start', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const main = FlakyBroker.flaky('main').configure({}).attach();
    main.failOpen = new BrokerUnavailableError({ broker: 'main', op: 'connect' });
    await expect(new BrokerHost().connect()).rejects.toBeInstanceOf(BrokerUnavailableError);
  });

  // Last: its listener and producer stay in the registry, bound to the broker `events`.
  it('[7.1.3] an optional broker that cannot open lets the start go on, fails fast, comes back and subscribes its listeners', async () => {
    vi.useFakeTimers();
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const got: unknown[] = [];
    @Listener({ broker: 'events', purpose: 'audit' })
    class AuditListener {
      @OnEvent('audits.entry-written')
      written(data: unknown): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    @Producer({ broker: 'events' })
    class AuditProducer {
      @Publish('audits.entry-written')
      written(data: unknown): Promise<void> {
        return published(data);
      }
    }
    const events = FlakyBroker.flaky('events').configure({}).optional().attach();
    events.failOpen = new BrokerUnavailableError({ broker: 'events', op: 'connect' });
    const host = new BrokerHost();
    await host.connect();
    expect(listeners.list()).toHaveLength(0);
    expect((await health.check()).components['broker-events']).toMatchObject({
      status: 'DOWN',
      critical: false,
      required: false,
      usedBy: [AuditProducer.name, AuditListener.name],
    });
    await expect(events.publish('audits.entry-written', { data: 1 })).rejects.toBeInstanceOf(
      BrokerUnavailableError,
    );
    events.failOpen = undefined;
    await vi.advanceTimersByTimeAsync(1000);
    expect(connections.find('broker', 'events')?.isUp).toBe(true);
    expect(listeners.list()).toHaveLength(1);
    await events.publish('audits.entry-written', { data: 2 });
    await events.drain();
    expect(got).toEqual([2]);
    await host.close();
  });
});

describe('[7.2] tasks of leyyo run', () => {
  // After [7.1.3]: its listener and producer stay in the registry, bound to the broker `events`.
  it('[7.2.1] a task run opens the broker and declares the producers but subscribes no listener', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const got: unknown[] = [];
    @Listener({ broker: 'events', purpose: 'report' })
    class ReportListener {
      @OnEvent('reports.report-made')
      made(data: unknown): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    expect(ReportListener.name).toBe('ReportListener');
    const events = BrokerMemory.create('events').configure({}).attach();
    const declare = vi.spyOn(events, 'declare');
    tasks.$testRequest('broker.replay');
    try {
      const host = new BrokerHost();
      await host.connect();
      expect(events.isConnected).toBe(true);
      expect(declare).toHaveBeenCalledWith('audits.entry-written');
      expect(listeners.list()).toHaveLength(0);
      await events.publish('reports.report-made', { data: 1 });
      await events.drain();
      expect(got).toEqual([]);
      await host.close();
    } finally {
      tasks.$testReset();
    }
  });
});
