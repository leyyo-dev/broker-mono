import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, transportPolicy } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { brokers } from '@leyyo/broker';
import { BROKER_KAFKA_CONFIG, BrokerKafka } from '@leyyo/broker-kafka';

afterEach(() => {
  brokers.$testReset();
  config.$testReset();
  transportPolicy.$testReset();
});

/** Loads a config of `environment` with `env`. */
function load(environment: string, env: Record<string, string> = {}): void {
  config.load({ sources: [testTool.source({ DEPLOY_ENV: environment, ...env })] });
}

/** The `ssl` the driver hands the client, for the brokers and the `ssl` of its options. */
function sslOf(broker: BrokerKafka): unknown {
  const options = broker.$leyyo.options();
  return (
    broker as unknown as {
      _sslOf(brokers: readonly string[], ssl: boolean | undefined): { ssl?: unknown };
    }
  )._sslOf(options.brokers, options.ssl).ssl;
}

describe('transport policy (common-1660)', () => {
  test('[broker-t385] off loopback ssl: false is refused at attach in production, with SASL or without', () => {
    load('production');
    for (const native of [{}, { sasl: { mechanism: 'plain', username: 'app', password: 's' } }]) {
      assert.equal(
        testTool.codeOf(() =>
          BrokerKafka.create()
            .configure({ brokers: ['kafka.internal:9092'], ssl: false })
            .native(native as never)
            .attach(),
        ),
        'leyyo.core.transport.refused',
      );
      brokers.$testReset();
    }
  });

  test('[broker-t386] without ssl TLS is on off loopback, and left to .native(...) on loopback', () => {
    load('production');
    const remote = BrokerKafka.create()
      .configure({ brokers: ['localhost:9092', 'kafka.internal:9092'] })
      .attach();
    assert.equal(sslOf(remote), true);
    const local = BrokerKafka.create('local')
      .configure({ brokers: ['localhost:9092'] })
      .attach();
    assert.equal(sslOf(local), undefined);
    const native = BrokerKafka.create('native')
      .configure({ brokers: ['127.0.0.1:9092'] })
      .native({ ssl: true })
      .attach();
    assert.equal(sslOf(native), true);
    testMatch.same(transportPolicy.exceptions(), []);
  });

  test('[broker-t387] an exception with a reason is accepted in production, from the options or BROKER_KAFKA_INSECURE_REASON', () => {
    load('production', {
      BROKER_KAFKA_BROKERS: 'kafka.internal:9092',
      BROKER_KAFKA_SSL: 'false',
      BROKER_KAFKA_INSECURE_REASON: 'mTLS by the mesh',
    });
    BrokerKafka.create().configure(BROKER_KAFKA_CONFIG).attach().$leyyo.options();
    BrokerKafka.create('orders')
      .configure({
        brokers: ['kafka.internal:9092'],
        ssl: false,
        insecure: { reason: 'legacy cluster on a closed network' },
      })
      .native({ sasl: { mechanism: 'plain', username: 'app', password: 's' } })
      .attach();
    testMatch.like(transportPolicy.exceptions(), [
      { kind: 'kafka', name: 'main', tls: 'none', reason: 'mTLS by the mesh' },
      {
        kind: 'kafka',
        name: 'orders',
        hasCredentials: true,
        reason: 'legacy cluster on a closed network',
      },
    ]);
    assert.equal(transportPolicy.exceptions().length, 2);
    assert.equal(
      testTool.codeOf(() =>
        BrokerKafka.create('blank')
          .configure({ brokers: ['kafka.internal:9092'], ssl: false, insecure: { reason: '' } })
          .attach(),
      ),
      'leyyo.core.transport.no-reason',
    );
  });

  test('[broker-t388] on loopback ssl: false goes without an exception, also from the config', () => {
    load('production', { BROKER_KAFKA_BROKERS: 'localhost:9092;127.0.0.1:9093' });
    BrokerKafka.create().configure(BROKER_KAFKA_CONFIG).attach().$leyyo.options();
    BrokerKafka.create('local')
      .configure({ brokers: ['localhost:9092'], ssl: false })
      .attach();
    testMatch.same(transportPolicy.exceptions(), []);
  });
});
