import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { stereotypes } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { brokers, BrokerHost } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';

afterEach(() => {
  brokers.$testReset();
});

describe('setup', () => {
  test('[broker-t169] each setup method is called once', () => {
    const setup = BrokerMemory.create('a').configure({ retries: 1 });
    assert.equal(
      testTool.codeOf(() => setup.configure({ retries: 2 })),
      'leyyo.core.setup.repeated-option',
    );
  });

  test('[broker-t170] checks the options', () => {
    assert.equal(
      testTool.codeOf(() => BrokerMemory.create('b').configure({ retries: -1 }).attach()),
      'leyyo.broker.invalid-options',
    );
  });
});

describe('stereotype', () => {
  test('[broker-t171] an attached broker is a `broker` with its driver as the sub-kind', () => {
    const main = BrokerMemory.create('main').configure({}).attach();
    assert.equal(stereotypes.of(main)?.kind, 'broker');
    assert.equal(stereotypes.of(main)?.sub, 'memory');
  });
});

describe('configure', () => {
  test('[broker-t172] the memory broker has no config to read', () => {
    assert.equal(
      testTool.codeOf(() => BrokerMemory.create('ref').configure('leyyo.x.Config').attach()),
      'leyyo.core.config.no-config',
    );
  });

  test('[broker-t173] create() and create("main") are the same name', () => {
    BrokerMemory.create().configure({}).attach();
    assert.equal(
      testTool.codeOf(() => BrokerMemory.create('main').configure({}).attach()),
      'leyyo.broker.duplicate-name',
    );
  });

  test('[broker-t174] $leyyo.build() makes a broker outside the pool', async () => {
    const owned = BrokerMemory.create('owned').configure({ retries: 0 }).$leyyo.build();
    assert.equal(brokers.find('owned'), undefined);
    testMatch.same(owned.$leyyo.options(), { retries: 0 });
    // A built setup is not pending, so the start goes on.
    await new BrokerHost().connect();
  });
});
