import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, DeveloperError, logger, registry, Sealed, stereotypes } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  BrokerAuthenticationError,
  BrokerMessageTooLargeError,
  BrokerQuotaError,
  brokers,
  BrokerTimeoutError,
  BrokerUnavailableError,
} from '@leyyo/broker';
import { ServiceBusAdministrationClient } from '@azure/service-bus';
import { azureCredentials } from '@leyyo/cloud-azure';
import { BROKER_AZURE_CONFIG, BrokerAzure, BrokerAzureConfig } from '@leyyo/broker-azure';

afterEach(() => {
  brokers.$testReset();
  config.$testReset();
});

describe('setup without Azure', () => {
  test('[broker-t64] the clients do not exist before connecting', () => {
    const broker = BrokerAzure.create('early').configure({}).attach();
    assert.equal(broker.isConnected, false);
    assert.throws(() => broker.native, testMatch.error({ code: 'leyyo.broker.not-open' }));
  });

  test('[broker-t65] connecting without a connection is a developer error', async () => {
    config.load({ sources: [testTool.source()] });
    const error = await testTool.rejectionOf(
      BrokerAzure.create('none').configure(BROKER_AZURE_CONFIG).attach().connect(),
    );
    assert.equal((error as DeveloperError).code, 'leyyo.broker.azure.missing-connection');
  });

  test('[broker-t66] each setup method is called once', () => {
    const setup = BrokerAzure.create('twice').configure({ sessions: false });
    assert.throws(() => setup.configure({ sessions: true }), DeveloperError);
  });
});

describe('names', () => {
  test('[broker-t67] a subscription is named after its group', () => {
    assert.equal(BrokerAzure.subscriptionOf('orders-service.billing'), 'orders-service.billing');
  });

  test('[broker-t68] a long subscription name ends with a hash and stays within 50', () => {
    const name = BrokerAzure.subscriptionOf(`orders-service.billing.${'pod-'.repeat(10)}`);
    assert.equal(name.length, 50);
    assert.match(name, /-[0-9a-f]{8}$/);
  });
});

describe('stereotype', () => {
  test('[broker-t69] an attached Service Bus broker is a `broker:azure-servicebus`', () => {
    const broker = BrokerAzure.create('typed').configure({}).attach();
    assert.equal(stereotypes.of(broker)?.kind, 'broker');
    assert.equal(stereotypes.of(broker)?.sub, 'azure-servicebus');
  });
});

describe('config', () => {
  test('[broker-t70] a named broker reads BROKER_AZURE_<NAME>_*', () => {
    const orders = BrokerAzure.create('orders').configure(BROKER_AZURE_CONFIG).attach();
    config.load({
      sources: [
        testTool.source(
          {
            BROKER_AZURE_ORDERS_CONNECTION_STRING: 'Endpoint=sb://x/',
            BROKER_AZURE_ORDERS_SESSIONS: 'false',
          },
          'env',
        ),
      ],
    });
    testMatch.like(orders.$leyyo.options(), {
      connectionString: 'Endpoint=sb://x/',
      sessions: false,
    });
  });

  test('[broker-t71] the Entra ID fields of @leyyo/cloud-azure are read under BROKER_AZURE_*', () => {
    const broker = BrokerAzure.create().configure(BROKER_AZURE_CONFIG).attach();
    config.load({
      sources: [
        testTool.source(
          {
            BROKER_AZURE_NAMESPACE: 'acme.servicebus.windows.net',
            BROKER_AZURE_TENANT_ID: 'tenant',
            BROKER_AZURE_CLIENT_ID: 'app',
            BROKER_AZURE_CLIENT_SECRET: 'secret',
          },
          'env',
        ),
      ],
    });
    testMatch.like(broker.$leyyo.options(), {
      namespace: 'acme.servicebus.windows.net',
      tenantId: 'tenant',
      clientId: 'app',
      clientSecret: 'secret',
    });
  });

  test('[broker-t72] a namespace without a credential gets the Entra ID credential of the options', async () => {
    const credential = { getToken: () => Promise.resolve(null) };
    const credentialOf = vi.spyOn(azureCredentials, 'credentialOf').mockReturnValue(credential);
    const exists = vi
      .spyOn(ServiceBusAdministrationClient.prototype, 'topicExists')
      .mockResolvedValue(false);
    try {
      const broker = BrokerAzure.create('entra')
        .configure({ namespace: 'acme.servicebus.windows.net', managedIdentityClientId: 'mi' })
        .attach();
      await broker.connect();
      assert.equal(credentialOf.mock.calls.length, 1);
      assert.equal(credentialOf.mock.calls[0]?.[0].managedIdentityClientId, 'mi');
      await broker.close();
      // A connection string needs no Entra ID credential.
      const byString = BrokerAzure.create('string')
        .configure({
          connectionString:
            'Endpoint=sb://acme.servicebus.windows.net/;SharedAccessKeyName=k;SharedAccessKey=s',
        })
        .attach();
      await byString.connect();
      assert.equal(credentialOf.mock.calls.length, 1);
      await byString.close();
    } finally {
      credentialOf.mockRestore();
      exists.mockRestore();
    }
  });

  test('[broker-t73] a connection string with Entra ID options or a credential is a developer error', async () => {
    const connectionString = 'Endpoint=sb://x/;SharedAccessKeyName=k;SharedAccessKey=s';
    for (const [name, options] of [
      ['string-and-entra', { connectionString, managedIdentityClientId: 'mi' }],
      [
        'string-and-credential',
        { connectionString, credential: { getToken: () => Promise.resolve(null) } },
      ],
    ] as const) {
      const error = await testTool.rejectionOf(
        BrokerAzure.create(name).configure(options).attach().connect(),
      );
      assert.equal((error as DeveloperError).code, 'leyyo.broker.azure.repeated-credential');
    }
  });
});

describe('receiving', () => {
  test('[broker-t424] Service Bus prepares the subscription before activation and acquires sessions only after success', async () => {
    const broker = BrokerAzure.create('activation')
      .configure({ connectionString: 'Endpoint=sb://localhost/', sessions: true })
      .attach();
    const subscriptionExists = vi.fn(() => Promise.resolve(true));
    const holdSession = Promise.withResolvers<{ close(): Promise<void> }>();
    const acceptNextSession = vi.fn(() => holdSession.promise);
    const inner = broker as unknown as {
      _client: unknown;
      consume: (options: object) => Promise<{ stop: () => Promise<void> }>;
    };
    inner._client = { messages: { acceptNextSession }, admin: { subscriptionExists } };
    const subscribe = (activationOutcome: Promise<boolean>) =>
      inner.consume({
        group: 'billing.invoices',
        topics: ['orders.order-created'],
        fromBeginning: false,
        isBroadcast: false,
        activationOutcome,
        onMessage: () => Promise.resolve(),
      });
    const approved = Promise.withResolvers<boolean>();
    try {
      const rejected = await subscribe(Promise.resolve(false));
      assert.equal(subscriptionExists.mock.calls.length, 1);
      await rejected.stop();
      assert.equal(acceptNextSession.mock.calls.length, 0);

      const consumer = await subscribe(approved.promise);
      try {
        assert.equal(acceptNextSession.mock.calls.length, 0);
        approved.resolve(true);
        await vi.waitFor(() => {
          assert.equal(acceptNextSession.mock.calls.length, 1);
        });
      } finally {
        await consumer.stop();
      }
    } finally {
      approved.resolve(false);
      holdSession.resolve({ close: () => Promise.resolve() });
      inner._client = undefined;
    }
  });

  test('[broker-t74] a receive that fails is logged and tried again; the worker goes on; a body of a binary format stays bytes', async () => {
    const broker = BrokerAzure.create('failing')
      .configure({ connectionString: 'Endpoint=sb://localhost/', sessions: false })
      .attach();
    let calls = 0;
    const got: (string | Uint8Array)[] = [];
    const receiver = {
      receiveMessages: () => {
        calls++;
        if (calls === 1) {
          return Promise.reject(new Error('link detached'));
        }
        if (calls === 2) {
          return Promise.resolve([
            { body: Buffer.from('"one"'), applicationProperties: {} },
            { body: Buffer.from([0, 0xff]), applicationProperties: {} },
          ]);
        }
        return new Promise((resolve) =>
          setTimeout(() => {
            resolve([]);
          }, 20),
        );
      },
      completeMessage: () => Promise.resolve(),
      abandonMessage: () => Promise.resolve(),
      close: () => Promise.resolve(),
    };
    const fake = {
      messages: { createReceiver: () => receiver, close: () => Promise.resolve() },
      admin: { subscriptionExists: () => Promise.resolve(true) },
    };
    const inner = broker as unknown as {
      _client: unknown;
      consume: (options: object) => Promise<{ stop: () => Promise<void> }>;
    };
    inner._client = fake;
    const unhandled: unknown[] = [];
    const onUnhandled = (e: unknown): void => void unhandled.push(e);
    process.on('unhandledRejection', onUnhandled);
    try {
      const consumer = await inner.consume({
        group: 'billing.invoices',
        topics: ['orders.order-created'],
        fromBeginning: false,
        isBroadcast: false,
        onMessage: (_topic: string, message: { value: string | Uint8Array }) => {
          got.push(message.value);
          return Promise.resolve();
        },
      });
      await vi.waitFor(() => {
        testMatch.same(got, ['"one"', Buffer.from([0, 0xff])]);
      }, 5000);
      await consumer.stop();
    } finally {
      process.off('unhandledRejection', onUnhandled);
      inner._client = undefined;
    }
    testMatch.same(unhandled, []);
  });

  test('[broker-t402] message locks are renewed 30 minutes at least, longer when the tries of a message may take longer', async () => {
    const broker = BrokerAzure.create('locks')
      .configure({ connectionString: 'Endpoint=sb://localhost/', sessions: false })
      .attach();
    const renewals: number[] = [];
    const receiver = {
      receiveMessages: () =>
        new Promise((resolve) =>
          setTimeout(() => {
            resolve([]);
          }, 20),
        ),
      completeMessage: () => Promise.resolve(),
      abandonMessage: () => Promise.resolve(),
      close: () => Promise.resolve(),
    };
    const inner = broker as unknown as {
      _client: unknown;
      consume: (options: object) => Promise<{ stop: () => Promise<void> }>;
    };
    inner._client = {
      messages: {
        createReceiver: (
          _topic: string,
          _subscription: string,
          options: { maxAutoLockRenewalDurationInMs: number },
        ) => {
          renewals.push(options.maxAutoLockRenewalDurationInMs);
          return receiver;
        },
        close: () => Promise.resolve(),
      },
      admin: { subscriptionExists: () => Promise.resolve(true) },
    };
    try {
      for (const maxHandlingMs of [undefined, 60_000, 2 * 3_600_000]) {
        const consumer = await inner.consume({
          group: 'billing.invoices',
          topics: ['orders.order-created'],
          fromBeginning: false,
          isBroadcast: false,
          ...(maxHandlingMs === undefined ? {} : { maxHandlingMs }),
          onMessage: () => Promise.resolve(),
        });
        await vi.waitFor(() => {
          assert.equal(renewals.length > 0, true);
        });
        await consumer.stop();
        const renewal = renewals.splice(0).at(-1) ?? 0;
        assert.ok(renewal >= 30 * 60_000, String(renewal));
        assert.ok(renewal > (maxHandlingMs ?? 0), String(renewal));
      }
    } finally {
      inner._client = undefined;
    }
  });

  test('[broker-t75] a broadcast subscription Service Bus deleted on idle is created again', async () => {
    const broker = BrokerAzure.create('idle')
      .configure({ connectionString: 'Endpoint=sb://localhost/', sessions: false })
      .attach();
    let exists = true;
    const created: string[] = [];
    const gone = Object.assign(new Error('The messaging entity could not be found'), {
      code: 'MessagingEntityNotFound',
    });
    const receiver = {
      receiveMessages: () =>
        exists
          ? new Promise((resolve) =>
              setTimeout(() => {
                resolve([]);
              }, 5),
            )
          : Promise.reject(gone),
      completeMessage: () => Promise.resolve(),
      abandonMessage: () => Promise.resolve(),
      close: () => Promise.resolve(),
    };
    const fake = {
      messages: { createReceiver: () => receiver, close: () => Promise.resolve() },
      admin: {
        subscriptionExists: () => Promise.resolve(exists),
        createSubscription: (topic: string, name: string) => {
          created.push(`${topic}/${name}`);
          exists = true;
          return Promise.resolve({});
        },
        deleteSubscription: () => Promise.resolve({}),
      },
    };
    const inner = broker as unknown as {
      _client: unknown;
      consume: (options: object) => Promise<{ stop: () => Promise<void> }>;
    };
    inner._client = fake;
    const lines = logger.$testCapture();
    try {
      const consumer = await inner.consume({
        group: 'billing.cache-clear.pod-a',
        topics: ['orders.order-created'],
        fromBeginning: false,
        isBroadcast: true,
        onMessage: () => Promise.resolve(),
      });
      exists = false;
      await vi.waitFor(() => {
        assert.equal(created.length, 1);
      }, 5000);
      assert.ok(
        lines.some(
          (l) => l.message === 'the subscription of a consumer was gone; it is created again',
        ),
      );
      await consumer.stop();
    } finally {
      inner._client = undefined;
      logger.$testReset();
    }
  });
});

describe('stopping', () => {
  test('[broker-t288] a stop ends a batch at its next message: the rest is given back unhandled', async () => {
    const broker = BrokerAzure.create('batch-stop')
      .configure({ connectionString: 'Endpoint=sb://localhost/', sessions: false })
      .attach();
    const batch = ['one', 'two', 'three'].map((id) => ({
      messageId: id,
      body: Buffer.from(`"${id}"`),
      applicationProperties: {},
    }));
    let isReceived = false;
    const completed: unknown[] = [];
    const abandoned: unknown[] = [];
    const receiver = {
      receiveMessages: () => {
        if (!isReceived) {
          isReceived = true;
          return Promise.resolve(batch);
        }
        return new Promise((resolve) =>
          setTimeout(() => {
            resolve([]);
          }, 20),
        );
      },
      completeMessage: (m: { messageId: string }) => {
        completed.push(m.messageId);
        return Promise.resolve();
      },
      abandonMessage: (m: { messageId: string }) => {
        abandoned.push(m.messageId);
        return Promise.resolve();
      },
      close: () => Promise.resolve(),
    };
    const inner = broker as unknown as {
      _client: unknown;
      consume: (options: object) => Promise<{ stop: () => Promise<void> }>;
    };
    inner._client = {
      messages: { createReceiver: () => receiver, close: () => Promise.resolve() },
      admin: { subscriptionExists: () => Promise.resolve(true) },
    };
    let handled = 0;
    let finish: () => void = () => undefined;
    try {
      const consumer = await inner.consume({
        group: 'billing.invoices',
        topics: ['orders.order-created'],
        fromBeginning: false,
        isBroadcast: false,
        onMessage: () => {
          handled++;
          return new Promise<void>((resolve) => {
            finish = resolve;
          });
        },
      });
      await vi.waitFor(() => {
        assert.equal(handled, 1);
      });
      const stopping = consumer.stop();
      finish();
      await stopping;
    } finally {
      inner._client = undefined;
    }
    assert.equal(handled, 1);
    testMatch.same(completed, ['one']);
    testMatch.same(abandoned, ['two', 'three']);
  });
});

describe('sealed fields', () => {
  test('[broker-t76] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
    const sealed = registry
      .decoratorsOf(BrokerAzureConfig, { def: registry.get(Sealed) })
      .map((e) => e.member)
      .sort();
    testMatch.same(sealed, [
      'adminConnectionString',
      'authorityHost',
      'clientCertificatePassword',
      'clientCertificatePath',
      'clientId',
      'clientSecret',
      'connectionString',
      'eventLedger',
      'federatedTokenFile',
      'insecure',
      'managedIdentityClientId',
      'namespace',
      'sessions',
      'tenantId',
    ]);
  });
});

describe('failures of Service Bus', () => {
  test('[broker-t77] a busy namespace, a quota, a timeout and a message too large fail the call only', () => {
    const broker = BrokerAzure.create('limits').configure({}).attach();
    const map = (e: unknown): unknown =>
      (broker as unknown as { mapError(e: unknown, op: string): unknown }).mapError(e, 'publish');
    const failure = (code: string): Error =>
      Object.assign(new Error(code), { name: 'ServiceBusError', code });
    const busy = map(failure('ServiceBusy'));
    assert.ok(busy instanceof BrokerQuotaError);
    assert.equal(busy.params['$status'], 429);
    assert.ok(map(failure('QuotaExceeded')) instanceof BrokerQuotaError);
    assert.ok(
      map(Object.assign(new Error('too many'), { name: 'RestError', statusCode: 429 })) instanceof
        BrokerQuotaError,
    );
    assert.ok(map(failure('ServiceTimeout')) instanceof BrokerTimeoutError);
    assert.ok(map(failure('MessageSizeExceeded')) instanceof BrokerMessageTooLargeError);
    assert.ok(map(failure('ServiceCommunicationProblem')) instanceof BrokerUnavailableError);
  });
});

describe('a consumer whose worker fails', () => {
  test('[broker-t78] a worker that ends with an error is logged, never an unhandled rejection, and the stop ends', async () => {
    const broker = BrokerAzure.create('broken')
      .configure({ connectionString: 'Endpoint=sb://localhost/', sessions: false })
      .attach();
    const inner = broker as unknown as {
      _client: unknown;
      _subscribe(): Promise<void>;
      _work(): Promise<void>;
      consume(options: object): Promise<{ stop(): Promise<void> }>;
    };
    inner._client = { messages: {}, admin: {} };
    inner._subscribe = () => Promise.resolve();
    inner._work = () => Promise.reject(new Error('the client went away'));
    const unhandled: unknown[] = [];
    const onUnhandled = (e: unknown): void => void unhandled.push(e);
    process.on('unhandledRejection', onUnhandled);
    try {
      const consumer = await inner.consume({
        group: 'billing.invoices',
        topics: ['orders.order-created'],
        fromBeginning: false,
        isBroadcast: false,
        onMessage: () => Promise.resolve(),
      });
      await testTool.settle(20);
      await consumer.stop();
    } finally {
      process.off('unhandledRejection', onUnhandled);
      inner._client = undefined;
    }
    testMatch.same(unhandled, []);
  });
});

describe('the health check and refused grants', () => {
  test('[broker-t79] the health check asks whether a topic exists; UnauthorizedAccess and a 401 or 403 are BrokerAuthenticationError', async () => {
    const broker = BrokerAzure.create('pinged').configure({}).attach();
    const inner = broker as unknown as { _client: unknown };
    const asked: string[] = [];
    inner._client = {
      messages: {},
      admin: {
        topicExists: (name: string) => {
          asked.push(name);
          return Promise.resolve(false);
        },
      },
    };
    try {
      await broker.ping();
      testMatch.same(asked, ['leyyo-connection-check']);
    } finally {
      inner._client = undefined;
    }
    const map = (e: unknown): unknown =>
      (broker as unknown as { mapError(e: unknown, op: string): unknown }).mapError(e, 'publish');
    assert.ok(
      map(Object.assign(new Error('no claim'), { code: 'UnauthorizedAccess' })) instanceof
        BrokerAuthenticationError,
    );
    for (const statusCode of [401, 403]) {
      assert.ok(
        map(Object.assign(new Error('refused'), { statusCode })) instanceof
          BrokerAuthenticationError,
        String(statusCode),
      );
    }
  });

  test('[broker-t80] the senders of the topics are bounded by maxTopics; an evicted one is closed', async () => {
    const broker = BrokerAzure.create('bounded').configure({ maxTopics: 1 }).attach();
    const inner = broker as unknown as { _client: unknown; _senderOf(topic: string): unknown };
    const closed: string[] = [];
    inner._client = {
      messages: {
        createSender: (topic: string) => ({
          close: () => {
            closed.push(topic);
            return Promise.resolve();
          },
        }),
      },
      admin: {},
    };
    try {
      inner._senderOf('orders.order-created');
      inner._senderOf('orders.order-paid');
      await testTool.settle(5);
      testMatch.same(closed, ['orders.order-created']);
    } finally {
      inner._client = undefined;
    }
  });
});
