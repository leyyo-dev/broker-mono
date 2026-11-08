import { afterEach, describe, expect, it } from 'vitest';
import { DeveloperError, stereotypes } from '@leyyo/core';
import { brokers, BrokerHost } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';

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
  it('[3.1.1] finds an attached connection by its name, `main` without one', () => {
    const events = BrokerMemory.create('events').configure({}).attach();
    const unnamed = BrokerMemory.create().configure({}).attach();
    expect(unnamed.name).toBe('main');
    expect(brokers.get('events')).toBe(events);
    expect(brokers.get()).toBe(unnamed);
    expect(brokers.find('other')).toBeUndefined();
    expect(brokers.list()).toEqual([events, unnamed]);
  });

  it('[3.1.2] get throws for a missing name', () => {
    expect(codeOf(() => brokers.get('other'))).toBe('leyyo.broker.not-found');
  });

  it('[3.1.3] refuses a second connection of the same name', () => {
    BrokerMemory.create('main').configure({}).attach();
    expect(codeOf(() => BrokerMemory.create('main').configure({}).attach())).toBe(
      'leyyo.broker.duplicate-name',
    );
  });
});

describe('[3.2] setup', () => {
  it('[3.2.1] each setup method is called once and a setup is attached once', () => {
    const setup = BrokerMemory.create('a').configure({ retries: 1 });
    expect(codeOf(() => setup.configure({ retries: 2 }))).toBe('leyyo.broker.repeated-option');
    setup.attach();
    expect(codeOf(() => setup.attach())).toBe('leyyo.broker.attached');
  });

  it('[3.2.2] checks the name and the options', () => {
    expect(codeOf(() => BrokerMemory.create('Main').configure({}).attach())).toBe(
      'leyyo.broker.invalid-name',
    );
    expect(codeOf(() => BrokerMemory.create('b').configure({ retries: -1 }).attach())).toBe(
      'leyyo.broker.invalid-options',
    );
  });
});

describe('[3.3] host', () => {
  it('[3.3.1] opens every connection at bootstrap and closes them at shutdown', async () => {
    const one = BrokerMemory.create('one').configure({}).attach();
    const two = BrokerMemory.create('two').configure({}).attach();
    const host = new BrokerHost();
    await host.connect();
    expect([one.isConnected, two.isConnected]).toEqual([true, true]);
    await host.close();
    expect([one.isConnected, two.isConnected]).toEqual([false, false]);
  });

  it('[3.3.2] a setup left without attach() and its options stops the bootstrap', async () => {
    BrokerMemory.create('lost');
    await expect(new BrokerHost().connect()).rejects.toThrow(DeveloperError);
  });
});

describe('[3.4] stereotype', () => {
  it('[3.4.1] an attached broker is a `broker` with its driver as the sub-kind', () => {
    const main = BrokerMemory.create('main').configure({}).attach();
    expect(stereotypes.of(main)?.kind).toBe('broker');
    expect(stereotypes.of(main)?.sub).toBe('memory');
  });
});

describe('[3.5] configure', () => {
  it('[3.5.1] a setup without .configure(...) cannot be attached', () => {
    expect(codeOf(() => BrokerMemory.create('bare').attach())).toBe('leyyo.broker.missing-options');
  });

  it('[3.5.2] the memory broker has no config to read', () => {
    expect(codeOf(() => BrokerMemory.create('ref').configure('leyyo.x.Config').attach())).toBe(
      'leyyo.broker.no-config',
    );
  });

  it('[3.5.3] create() and create("main") are the same name', () => {
    BrokerMemory.create().configure({}).attach();
    expect(codeOf(() => BrokerMemory.create('main').configure({}).attach())).toBe(
      'leyyo.broker.duplicate-name',
    );
  });

  it('[3.5.4] $leyyo.build() makes a broker outside the pool', async () => {
    const owned = BrokerMemory.create('owned').configure({ retries: 0 }).$leyyo.build();
    expect(brokers.find('owned')).toBeUndefined();
    expect(owned.$leyyo.options()).toEqual({ retries: 0 });
    // A built setup is not pending, so the start goes on.
    await new BrokerHost().connect();
  });
});
