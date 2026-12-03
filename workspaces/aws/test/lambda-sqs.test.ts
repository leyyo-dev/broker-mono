// The SQS trigger of a Lambda function (server-464): SNS envelopes of a group's queue go to the
// pushed listeners, and the messages given back come back as `batchItemFailures`.
import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { catalog, config, connections, Input, logger, Output, testResets } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { BrokerHost, brokers, Listener, listeners, OnEvent } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';
import { lambdaSqs, type SqsLambdaRecord } from '@leyyo/broker-aws';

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

@Listener({ purpose: 'lambda-orders' })
class LambdaOrderListener {
  @OnEvent('orders.lambda-created')
  @Input('string')
  @Output('undefined')
  created(data: string): Promise<void> {
    got.push(data);
    // `fail…` always fails its try.
    return data.startsWith('fail') ? Promise.reject(new Error('down')) : Promise.resolve();
  }
}

/** An SQS record holding the SNS envelope of `data` on `topic`. */
function record(id: string, data: unknown, topic = 'orders_lambda-created'): SqsLambdaRecord {
  return {
    messageId: id,
    body: JSON.stringify({
      TopicArn: `arn:aws:sns:eu-central-1:000000000000:${topic}`,
      Message: JSON.stringify(data),
      MessageAttributes: { headers: { Value: '{}' } },
    }),
    attributes: { ApproximateReceiveCount: '1' },
    eventSource: 'aws:sqs',
    eventSourceARN: 'arn:aws:sqs:eu-central-1:000000000000:orders_lambda',
  };
}

async function start(): Promise<void> {
  config.load({ sources: [testTool.source()] });
  listeners.useMode('push');
  BrokerMemory.create().configure({ eager: false }).attach();
  await new BrokerHost().connect();
  assert.equal(listeners.list().length, 1, LambdaOrderListener.name);
}

describe('the SQS trigger of Lambda', () => {
  test('[broker-t413] delivers SNS envelopes to the pushed listener and answers the failed ones', async () => {
    await start();
    got.length = 0;
    const trigger = lambdaSqs.trigger();
    const event = {
      Records: [record('m1', 'a'), record('m2', 'fail-b'), { ...record('m3', 'c'), body: 'x' }],
    };
    assert.equal(trigger.matches(event), true);
    assert.equal(trigger.matches({ version: '2.0', rawPath: '/' }), false);
    const answer = await trigger.handle(event);
    // A failed try with tries left and a body that is no SNS envelope are given back to SQS.
    testMatch.same(answer, {
      batchItemFailures: [{ itemIdentifier: 'm2' }, { itemIdentifier: 'm3' }],
    });
    testMatch.same(got, ['a', 'fail-b']);
    assert.equal(
      await testTool.rejectionCodeOf(trigger.handle({ Records: [] })),
      'leyyo.broker.aws.not-sqs-event',
    );
  });

  test('[broker-t414] on a FIFO queue every record after one given back is given back untried', async () => {
    await start();
    got.length = 0;
    const fifo = (r: SqsLambdaRecord): SqsLambdaRecord => ({
      ...r,
      eventSourceARN: `${r.eventSourceARN ?? ''}.fifo`,
    });
    const answer = await lambdaSqs.trigger().handle({
      Records: [fifo(record('f1', 'a')), fifo(record('f2', 'fail-b')), fifo(record('f3', 'c'))],
    });
    testMatch.same(answer, {
      batchItemFailures: [{ itemIdentifier: 'f2' }, { itemIdentifier: 'f3' }],
    });
    testMatch.same(got, ['a', 'fail-b']);
  });
});
