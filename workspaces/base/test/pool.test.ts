import { afterEach, describe, expect, it } from 'vitest';
import { DeveloperError, stereotypes } from '@leyyo/core';
import { brokers, BrokerHost } from '@leyyo/broker';
import { MemoryBroker } from '@leyyo/broker/testing';

/** The key of a developer error, or `undefined` for anything else. */
function codeOf(call: () => unknown): string | undefined {
  try {
    call();
  } catch (e) {
    return e instanceof DeveloperError ? e.code : undefined;
  }
  return undefined;
}

afterEach(() => {
  brokers.$testReset();
});

describe('[3.1] pool', () => {
  it('[3.1.1] finds an attached connection by its name, `default` without one', () => {
    const main = MemoryBroker.create('main').attach();
    const unnamed = MemoryBroker.create().attach();
    expect(brokers.get('main')).toBe(main);
    expect(brokers.get()).toBe(unnamed);
    expect(brokers.find('other')).toBeUndefined();
    expect(brokers.list()).toEqual([main, unnamed]);
  });

  it('[3.1.2] get throws for a missing name', () => {
    expect(codeOf(() => brokers.get('other'))).toBe('leyyo.broker.not-found');
  });

  it('[3.1.3] refuses a second connection of the same name', () => {
    MemoryBroker.create('main').attach();
    expect(codeOf(() => MemoryBroker.create('main').attach())).toBe('leyyo.broker.duplicate-name');
  });
});

describe('[3.2] setup', () => {
  it('[3.2.1] each setup method is called once and a setup is attached once', () => {
    const setup = MemoryBroker.create('a').broker({ retries: 1 });
    expect(codeOf(() => setup.broker({ retries: 2 }))).toBe('leyyo.broker.repeated-option');
    setup.attach();
    expect(codeOf(() => setup.attach())).toBe('leyyo.broker.attached');
  });

  it('[3.2.2] checks the name and the options', () => {
    expect(codeOf(() => MemoryBroker.create('Main').attach())).toBe('leyyo.broker.invalid-name');
    expect(codeOf(() => MemoryBroker.create('b').broker({ retries: -1 }).attach())).toBe(
      'leyyo.broker.invalid-options',
    );
  });
});

describe('[3.3] host', () => {
  it('[3.3.1] opens every connection at bootstrap and closes them at shutdown', async () => {
    const one = MemoryBroker.create('one').attach();
    const two = MemoryBroker.create('two').attach();
    const host = new BrokerHost();
    await host.connect();
    expect([one.isConnected, two.isConnected]).toEqual([true, true]);
    await host.close();
    expect([one.isConnected, two.isConnected]).toEqual([false, false]);
  });

  it('[3.3.2] a setup never attached stops the bootstrap', async () => {
    MemoryBroker.create('lost');
    await expect(new BrokerHost().connect()).rejects.toThrow(DeveloperError);
  });
});

describe('[3.4] stereotype', () => {
  it('[3.4.1] an attached broker is a `broker` with its driver as the sub-kind', () => {
    const main = MemoryBroker.create('main').attach();
    expect(stereotypes.of(main)?.kind).toBe('broker');
    expect(stereotypes.of(main)?.sub).toBe('memory');
  });
});
