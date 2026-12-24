// The Service Bus trigger of Azure Functions (server-464): a message, or a batch, to the pushed
// listeners; a message given back makes the call throw, so the host abandons it.
import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { catalog, config, connections, Input, logger, Output, testResets } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  brokerPayloadChecks,
  BROKER_KEY_HEADER,
  BrokerHost,
  brokers,
  Listener,
  listeners,
  OnEvent,
} from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';
import { functionsServiceBus } from '@leyyo/broker-azure';

afterEach(async () => {
  await listeners.stop();
  connections.$testReset();
  listeners.$testReset();
  brokers.$testReset();
  config.$testReset();
  catalog.$testReset();
  logger.$testReset();
  await testResets.$testRun();
});

/** What the listener got, in order, with the key. */
const got: string[] = [];

@Listener({ purpose: 'functions-orders' })
class FunctionsOrderListener {
  @OnEvent('orders.functions-created')
  @Input('string')
  @Output('undefined')
  created(data: string): Promise<void> {
    got.push(data);
    return data.startsWith('fail') ? Promise.reject(new Error('down')) : Promise.resolve();
  }
}

async function start(): Promise<void> {
  config.load({ sources: [testTool.source()] });
  listeners.useMode('push');
  BrokerMemory.create().configure({ eager: false }).attach();
  await new BrokerHost().connect();
  assert.equal(listeners.list().length, 1, FunctionsOrderListener.name);
}

const options = { topic: 'orders.functions-created' };

describe('the Service Bus trigger of Azure Functions', () => {
  test('[broker-t415] one message: bytes, JSON text and a body the host parsed all reach the listener; one given back throws; a binary format stays bytes', async () => {
    await start();
    got.length = 0;
    const context = {
      triggerMetadata: {
        messageId: 'm1',
        deliveryCount: 1,
        applicationProperties: { [BROKER_KEY_HEADER]: 'k1', 'correlation-id': 'c1' },
      },
    };
    await functionsServiceBus.handle(Buffer.from('"a"'), context, options);
    await functionsServiceBus.handle('"b"', context, options);
    // The host parsed the JSON string "c" into c.
    await functionsServiceBus.handle('c', context, options);
    const error = await testTool.rejectionOf(
      functionsServiceBus.handle('fail-d', context, options),
    );
    // The error of the try, so the host logs why it abandons the message.
    assert.equal((error as Error).message, 'down');
    testMatch.same(got, ['a', 'b', 'c', 'fail-d']);
    // A binary format reaches the payload check byte for byte; its wire format is up to that.
    const seen: number[][] = [];
    brokerPayloadChecks.attach('main', {
      outgoing: () => Promise.resolve({}),
      incoming: () => Promise.resolve(),
      binary: {
        has: () => false,
        encode: () => Promise.reject(new Error('not published here')),
        decode: (_topic, payload) => {
          seen.push([...payload.value]);
          return Promise.resolve('binary');
        },
      },
    });
    const bytes = [0, 0, 0, 0, 7, 0xff, 0x80];
    await functionsServiceBus.handle(Uint8Array.from(bytes), context, options);
    testMatch.same(seen, [bytes]);
    assert.equal(got.at(-1), 'binary');
  });

  test('[broker-t416] a batch goes in its order and stops at the first message given back', async () => {
    await start();
    got.length = 0;
    const batch = ['a', 'fail-b', 'c'];
    const context = {
      triggerMetadata: {
        messageIdArray: ['b1', 'b2', 'b3'],
        deliveryCountArray: [1, 1, 1],
        applicationPropertiesArray: [{}, {}, {}],
      },
    };
    await testTool.rejectionOf(functionsServiceBus.handle(batch, context, options));
    testMatch.same(got, ['a', 'fail-b']);
  });
});
