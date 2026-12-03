import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, transportPolicy } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { brokers } from '@leyyo/broker';
import {
  BROKER_RABBITMQ_CONFIG,
  BrokerRabbitmq,
  type BrokerRabbitmqNative,
} from '@leyyo/broker-rabbitmq';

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
  test('[broker-t389] off loopback amqp://, amqps:// without verification or a plain host of .native(...) is refused at attach in production; amqps:// goes', () => {
    load('production');
    const cases: [string, BrokerRabbitmqNative][] = [
      ['amqp://app:secret@rabbit.internal:5672', {}],
      ['amqps://rabbit.internal:5671', { tls: { rejectUnauthorized: false } }],
      ['amqp://localhost:5672', { hosts: ['rabbit.internal:5672'] }],
    ];
    for (const [url, native] of cases) {
      assert.equal(
        testTool.codeOf(() => BrokerRabbitmq.create().configure({ url }).native(native).attach()),
        'leyyo.core.transport.refused',
      );
      brokers.$testReset();
    }
    BrokerRabbitmq.create().configure({ url: 'amqps://app:secret@rabbit.internal:5671' }).attach();
    BrokerRabbitmq.create('ca')
      .configure({ url: 'amqp://rabbit.internal:5671' })
      .native({ tls: { ca: 'a private CA' } })
      .attach();
    testMatch.same(transportPolicy.exceptions(), []);
  });

  test('[broker-t390] an exception with a reason is accepted in production, from the options or BROKER_RABBITMQ_INSECURE_REASON', () => {
    load('production', {
      BROKER_RABBITMQ_URL: 'amqp://app:secret@rabbit.internal:5672',
      BROKER_RABBITMQ_INSECURE_REASON: 'mTLS by the mesh',
    });
    BrokerRabbitmq.create().configure(BROKER_RABBITMQ_CONFIG).attach().$leyyo.options();
    BrokerRabbitmq.create('orders')
      .configure({
        url: 'amqp://app:secret@rabbit.internal:5672',
        insecure: { reason: 'legacy server on a closed network' },
      })
      .attach();
    testMatch.like(transportPolicy.exceptions(), [
      {
        kind: 'rabbitmq',
        name: 'main',
        address: 'amqp://rabbit.internal:5672',
        tls: 'none',
        hasCredentials: true,
        reason: 'mTLS by the mesh',
      },
      { kind: 'rabbitmq', name: 'orders', reason: 'legacy server on a closed network' },
    ]);
    assert.equal(transportPolicy.exceptions().length, 2);
    assert.equal(
      testTool.codeOf(() =>
        BrokerRabbitmq.create('blank')
          .configure({ url: 'amqp://rabbit.internal:5672', insecure: { reason: '' } })
          .attach(),
      ),
      'leyyo.core.transport.no-reason',
    );
  });

  test('[broker-t391] on loopback amqp:// goes without an exception, also from the config', () => {
    load('production', { BROKER_RABBITMQ_URL: 'amqp://guest:guest@127.0.0.1:5672' });
    BrokerRabbitmq.create().configure(BROKER_RABBITMQ_CONFIG).attach().$leyyo.options();
    BrokerRabbitmq.create('local').configure({ url: 'amqp://localhost' }).attach();
    testMatch.same(transportPolicy.exceptions(), []);
  });
});
