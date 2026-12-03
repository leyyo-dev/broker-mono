import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, transportPolicy } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { brokers } from '@leyyo/broker';
import { BROKER_AZURE_CONFIG, BrokerAzure } from '@leyyo/broker-azure';

afterEach(() => {
  brokers.$testReset();
  config.$testReset();
  transportPolicy.$testReset();
});

/** Loads a config of `environment` with `env`. */
function load(environment: string, env: Record<string, string> = {}): void {
  config.load({ sources: [testTool.source({ DEPLOY_ENV: environment, ...env })] });
}

const EMULATOR =
  'Endpoint=sb://sb.internal;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=s;UseDevelopmentEmulator=true';

describe('transport policy (common-1660)', () => {
  test('[broker-t395] off loopback a connection string of the emulator is refused at attach in production; sb:// of a namespace goes over TLS', () => {
    load('production');
    for (const options of [
      { connectionString: EMULATOR },
      {
        connectionString:
          'Endpoint=sb://acme.servicebus.windows.net/;SharedAccessKeyName=k;SharedAccessKey=s',
        adminConnectionString: EMULATOR.replace('true', 'false'),
      },
    ]) {
      assert.equal(
        testTool.codeOf(() => BrokerAzure.create().configure(options).attach()),
        'leyyo.core.transport.refused',
      );
      brokers.$testReset();
    }
    BrokerAzure.create()
      .configure({
        connectionString:
          'Endpoint=sb://acme.servicebus.windows.net/;SharedAccessKeyName=k;SharedAccessKey=s',
      })
      .attach();
    BrokerAzure.create('entra').configure({ namespace: 'acme.servicebus.windows.net' }).attach();
    testMatch.same(transportPolicy.exceptions(), []);
  });

  test('[broker-t396] an exception with a reason is accepted in production, from the options or BROKER_AZURE_INSECURE_REASON', () => {
    load('production', {
      BROKER_AZURE_CONNECTION_STRING: EMULATOR,
      BROKER_AZURE_INSECURE_REASON: 'the emulator on a closed network',
    });
    BrokerAzure.create().configure(BROKER_AZURE_CONFIG).attach().$leyyo.options();
    testMatch.like(transportPolicy.exceptions(), [
      {
        kind: 'servicebus',
        name: 'main',
        address: 'sb://sb.internal',
        tls: 'none',
        hasCredentials: true,
        reason: 'the emulator on a closed network',
      },
      { kind: 'servicebus-admin', name: 'main', reason: 'the emulator on a closed network' },
    ]);
    assert.equal(
      testTool.codeOf(() =>
        BrokerAzure.create('blank')
          .configure({ connectionString: EMULATOR, insecure: { reason: '' } })
          .attach(),
      ),
      'leyyo.core.transport.no-reason',
    );
  });

  test('[broker-t397] the emulator on loopback goes without an exception, also from the config', () => {
    const local = EMULATOR.replace('sb.internal', 'localhost');
    load('production', { BROKER_AZURE_CONNECTION_STRING: local });
    BrokerAzure.create().configure(BROKER_AZURE_CONFIG).attach().$leyyo.options();
    BrokerAzure.create('local')
      .configure({
        connectionString: local.replace('localhost', '127.0.0.1'),
        adminConnectionString: local.replace('localhost', '127.0.0.1:5300'),
      })
      .attach();
    testMatch.same(transportPolicy.exceptions(), []);
  });
});
