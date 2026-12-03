// Pub/Sub push on Cloud Run functions (server-464): a CloudEvent or the body of a push
// subscription to the pushed listeners; a message given back makes the call throw.
import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { catalog, config, connections, Input, logger, Output, testResets } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { BrokerHost, brokers, Listener, listeners, OnEvent } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';
import { functionsPubsub, type PubsubPushBody } from '@leyyo/broker-gcp';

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

/** What the listener got, in order. */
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

/** The push body of `data`. */
const body = (data: string, id = 'p1'): PubsubPushBody => ({
  message: {
    data: Buffer.from(JSON.stringify(data)).toString('base64'),
    attributes: {},
    messageId: id,
  },
  subscription: 'projects/p/subscriptions/broker-mono.functions-orders--orders.functions-created',
  deliveryAttempt: 1,
});

/** The CloudEvent of `data`. */
const event = (data: string) => ({
  type: 'google.cloud.pubsub.topic.v1.messagePublished',
  source: '//pubsub.googleapis.com/projects/p/topics/orders.functions-created',
  data: body(data),
});

describe('Pub/Sub push on Cloud Run functions', () => {
  test('[broker-t417] a CloudEvent names its topic, a push body takes it from the options; one given back throws, anything else is refused', async () => {
    config.load({ sources: [testTool.source()] });
    listeners.useMode('push');
    BrokerMemory.create().configure({ eager: false }).attach();
    await new BrokerHost().connect();
    assert.equal(listeners.list().length, 1, FunctionsOrderListener.name);
    got.length = 0;
    await functionsPubsub.handle(event('a'));
    await functionsPubsub.handle(body('b'), { topic: 'orders.functions-created' });
    const error = await testTool.rejectionOf(functionsPubsub.handle(event('fail-c')));
    assert.equal((error as Error).message, 'down');
    testMatch.same(got, ['a', 'b', 'fail-c']);
    assert.equal(
      await testTool.rejectionCodeOf(functionsPubsub.handle(body('d'))),
      'leyyo.broker.gcp.not-pubsub-push',
    );
    assert.equal(
      await testTool.rejectionCodeOf(functionsPubsub.handle({ type: 'other' })),
      'leyyo.broker.gcp.not-pubsub-push',
    );
  });
});
