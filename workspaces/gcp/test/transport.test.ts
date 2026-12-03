import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, transportPolicy } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { brokers } from '@leyyo/broker';
import { BROKER_GCP_CONFIG, BrokerGcp } from '@leyyo/broker-gcp';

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
  test('[broker-t398] off loopback the emulator, of the options or an apiEndpoint of .native(...), is refused at attach in production; Google and its endpoints go', () => {
    load('production');
    for (const [options, native] of [
      [{ projectId: 'acme', emulatorHost: 'pubsub.internal:8085' }, {}],
      [{ projectId: 'acme' }, { apiEndpoint: 'pubsub.internal:8085' }],
      [
        { projectId: 'acme' },
        { apiEndpoint: 'europe-west1-pubsub.googleapis.com', emulatorMode: true },
      ],
    ] as const) {
      assert.equal(
        testTool.codeOf(() => BrokerGcp.create().configure(options).native(native).attach()),
        'leyyo.core.transport.refused',
      );
      brokers.$testReset();
    }
    BrokerGcp.create().configure({ projectId: 'acme' }).attach();
    BrokerGcp.create('regional')
      .configure({ projectId: 'acme' })
      .native({ apiEndpoint: 'europe-west1-pubsub.googleapis.com' })
      .attach();
    BrokerGcp.create('private')
      .configure({ projectId: 'acme' })
      .native({ apiEndpoint: 'pubsub.private.example:443', emulatorMode: false })
      .attach();
    testMatch.same(transportPolicy.exceptions(), []);
  });

  test('[broker-t399] an exception with a reason is accepted in production, from the options or BROKER_GCP_INSECURE_REASON', () => {
    load('production', {
      BROKER_GCP_PROJECT_ID: 'acme',
      BROKER_GCP_EMULATOR_HOST: 'pubsub.internal:8085',
      BROKER_GCP_INSECURE_REASON: 'the emulator on a closed network',
    });
    BrokerGcp.create().configure(BROKER_GCP_CONFIG).attach().$leyyo.options();
    testMatch.like(transportPolicy.exceptions(), [
      {
        kind: 'gcp-pubsub',
        name: 'main',
        address: 'pubsub.internal:8085',
        tls: 'none',
        hasCredentials: false,
        reason: 'the emulator on a closed network',
      },
    ]);
    assert.equal(
      testTool.codeOf(() =>
        BrokerGcp.create('blank')
          .configure({
            projectId: 'acme',
            emulatorHost: 'pubsub.internal:8085',
            insecure: { reason: '' },
          })
          .attach(),
      ),
      'leyyo.core.transport.no-reason',
    );
  });

  test('[broker-t400] the emulator on loopback goes without an exception, also from PUBSUB_EMULATOR_HOST through the config', () => {
    load('production', { BROKER_GCP_PROJECT_ID: 'acme', PUBSUB_EMULATOR_HOST: 'localhost:8085' });
    const main = BrokerGcp.create().configure(BROKER_GCP_CONFIG).attach();
    assert.equal(main.$leyyo.options().emulatorHost, 'localhost:8085');
    BrokerGcp.create('local')
      .configure({ projectId: 'acme', emulatorHost: '127.0.0.1:8085' })
      .attach();
    testMatch.same(transportPolicy.exceptions(), []);
  });
});
