import { afterEach, describe, expect, it } from 'vitest';
import { stereotypes } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { brokers, BrokerHost } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';

afterEach(() => {
  brokers.$testReset();
});

describe('[3.2] setup', () => {
  it('[3.2.1] each setup method is called once', () => {
    const setup = BrokerMemory.create('a').configure({ retries: 1 });
    expect(testTool.codeOf(() => setup.configure({ retries: 2 }))).toBe(
      'leyyo.broker.repeated-option',
    );
  });

  it('[3.2.2] checks the options', () => {
    expect(
      testTool.codeOf(() => BrokerMemory.create('b').configure({ retries: -1 }).attach()),
    ).toBe('leyyo.broker.invalid-options');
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
  it('[3.5.2] the memory broker has no config to read', () => {
    expect(
      testTool.codeOf(() => BrokerMemory.create('ref').configure('leyyo.x.Config').attach()),
    ).toBe('leyyo.broker.no-config');
  });

  it('[3.5.3] create() and create("main") are the same name', () => {
    BrokerMemory.create().configure({}).attach();
    expect(testTool.codeOf(() => BrokerMemory.create('main').configure({}).attach())).toBe(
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
