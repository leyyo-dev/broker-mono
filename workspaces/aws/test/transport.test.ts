import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, transportPolicy } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { brokers } from '@leyyo/broker';
import { BROKER_AWS_CONFIG, BrokerAws } from '@leyyo/broker-aws';

afterEach(() => {
  brokers.$testReset();
  config.$testReset();
  transportPolicy.$testReset();
});

/** Loads a config of `environment` with `env`. */
function load(environment: string, env: Record<string, string> = {}): void {
  config.load({ sources: [testTool.source({ DEPLOY_ENV: environment, ...env })] });
}

describe('transport policy (common-1660)', () => {
  test('[broker-t392] off loopback an http:// endpoint, of the options or of .native(...), is refused at attach in production; https:// and AWS go', () => {
    load('production');
    for (const [options, native] of [
      [{ region: 'eu-central-1', endpoint: 'http://sqs.internal:4566' }, {}],
      [{ region: 'eu-central-1' }, { sqs: { endpoint: 'http://sqs.internal:4566' } }],
    ] as const) {
      assert.equal(
        testTool.codeOf(() => BrokerAws.create().configure(options).native(native).attach()),
        'leyyo.core.transport.refused',
      );
      brokers.$testReset();
    }
    BrokerAws.create().configure({ region: 'eu-central-1' }).attach();
    BrokerAws.create('proxy')
      .configure({ region: 'eu-central-1', endpoint: 'https://sns.internal' })
      .attach();
    testMatch.same(transportPolicy.exceptions(), []);
  });

  test('[broker-t393] an exception with a reason is accepted in production, from the options or BROKER_AWS_INSECURE_REASON', () => {
    load('production', {
      BROKER_AWS_REGION: 'eu-central-1',
      BROKER_AWS_ENDPOINT: 'http://localstack.internal:4566',
      BROKER_AWS_INSECURE_REASON: 'LocalStack on a closed network',
    });
    BrokerAws.create().configure(BROKER_AWS_CONFIG).attach().$leyyo.options();
    testMatch.like(transportPolicy.exceptions(), [
      { kind: 'sns', name: 'main', tls: 'none', reason: 'LocalStack on a closed network' },
      { kind: 'sqs', name: 'main', tls: 'none', reason: 'LocalStack on a closed network' },
    ]);
    assert.equal(
      testTool.codeOf(() =>
        BrokerAws.create('blank')
          .configure({
            region: 'eu-central-1',
            endpoint: 'http://localstack.internal:4566',
            insecure: { reason: '' },
          })
          .attach(),
      ),
      'leyyo.core.transport.no-reason',
    );
  });

  test('[broker-t394] LocalStack on loopback goes without an exception, also from the config', () => {
    load('production', {
      BROKER_AWS_REGION: 'eu-central-1',
      BROKER_AWS_ENDPOINT: 'http://localhost:4566',
    });
    BrokerAws.create().configure(BROKER_AWS_CONFIG).attach().$leyyo.options();
    BrokerAws.create('local')
      .configure({ region: 'eu-central-1', endpoint: 'http://127.0.0.1:4566' })
      .attach();
    testMatch.same(transportPolicy.exceptions(), []);
  });
});
