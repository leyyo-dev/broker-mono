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
  type WireMessage,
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

  /** A broker on a fake client whose receivers hand out their messages by ten, and what they were asked. */
  const lockedBroker = (
    name: string,
    isSession: boolean,
    batchOf: (receivers: number) => object[],
    lock: Record<string, unknown> = {},
  ) => {
    const seen = { completed: [] as string[], abandoned: [] as string[], closed: 0, opened: 0 };
    const renewals: number[] = [];
    const open = (options: { maxAutoLockRenewalDurationInMs: number }): object => {
      renewals.push(options.maxAutoLockRenewalDurationInMs);
      const batch = batchOf(++seen.opened);
      return Object.assign(lock, {
        isClosed: false,
        receiveMessages: () =>
          batch.length > 0
            ? Promise.resolve(batch.splice(0, 10))
            : new Promise((resolve) => setTimeout(resolve, 20, [])),
        completeMessage: (m: { messageId: string }) => {
          seen.completed.push(m.messageId);
          return Promise.resolve();
        },
        abandonMessage: (m: { messageId: string }) => {
          seen.abandoned.push(m.messageId);
          return Promise.resolve();
        },
        close: () => {
          seen.closed++;
          return Promise.resolve();
        },
      });
    };
    const broker = BrokerAzure.create(name)
      .configure({ connectionString: 'Endpoint=sb://localhost/', sessions: isSession })
      .attach();
    const inner = broker as unknown as {
      _client: unknown;
      consume: (options: object) => Promise<{ stop: () => Promise<void> }>;
    };
    inner._client = {
      messages: {
        createReceiver: (_t: string, _s: string, options: never) => open(options),
        acceptNextSession: (_t: string, _s: string, options: never) =>
          Promise.resolve(open(options)),
        close: () => Promise.resolve(),
      },
      admin: { subscriptionExists: () => Promise.resolve(true) },
    };
    const consume = (onMessage: (topic: string, wire: WireMessage) => Promise<void>) =>
      inner.consume({
        group: 'billing.invoices',
        topics: ['orders.order-created'],
        fromBeginning: false,
        isBroadcast: false,
        maxHandlingMs: 600_000,
        onMessage,
      });
    return { inner, seen, renewals, consume };
  };
  const messageOf = (messageId: string, lockedForMs?: number): object => ({
    messageId,
    body: Buffer.from('{}'),
    applicationProperties: {},
    ...(lockedForMs === undefined ? {} : { lockedUntilUtc: new Date(Date.now() + lockedForMs) }),
  });
  /** A handler as the base runs it: it ends when the lease is lost. */
  const untilLost = (wire: WireMessage): Promise<void> =>
    new Promise((_resolve, reject) => {
      const end = (): void => {
        reject(wire.leaseLost?.reason as Error);
      };
      if (wire.leaseLost?.aborted === true) {
        end();
      } else {
        wire.leaseLost?.addEventListener('abort', end, { once: true });
      }
    });

  test('[broker-t618] a session whose lock is not renewed any more, or whose link closed, is lost: the signal of its message aborts, nothing is settled and the receiver is closed', async () => {
    for (const isLinkLost of [false, true]) {
      const lock: Record<string, unknown> = {
        sessionLockedUntilUtc: new Date(Date.now() + (isLinkLost ? 60_000 : 3500)),
      };
      const { inner, seen, consume } = lockedBroker(
        `lost-session-${String(isLinkLost)}`,
        true,
        (n) => (n === 1 ? [messageOf('one'), messageOf('two')] : []),
        lock,
      );
      const reasons: unknown[] = [];
      try {
        const consumer = await consume((_topic, wire) => {
          assert.ok(wire.leaseLost !== undefined);
          lock['isClosed'] = isLinkLost;
          return untilLost(wire).catch((e: unknown) => {
            reasons.push(e);
            throw e;
          });
        });
        await vi.waitFor(
          () => {
            assert.ok(seen.closed >= 1);
          },
          { timeout: 6000 },
        );
        await consumer.stop();
      } finally {
        inner._client = undefined;
      }
      assert.equal(reasons.length, 1);
      assert.ok(reasons[0] instanceof BrokerUnavailableError);
      testMatch.same(seen.completed, []);
      testMatch.same(seen.abandoned, []);
    }
  });

  test('[broker-t619] without sessions the lock of each message counts: a lost one is not settled, the rest goes back; a renewed lock and a clock that is ahead of the server lose nothing', async () => {
    const lost = messageOf('lost', 3500);
    const renewed = messageOf('renewed', 3500) as { lockedUntilUtc: Date };
    const { inner, seen, consume } = lockedBroker('lost-message', false, () => [
      messageOf('behind', -30_000),
      renewed,
      lost,
      messageOf('rest', 60_000),
    ]);
    const handled: unknown[] = [];
    try {
      const consumer = await consume(async (_topic, wire) => {
        handled.push(wire.messageId);
        if (wire.messageId === 'renewed') {
          renewed.lockedUntilUtc = new Date(Date.now() + 60_000);
          (lost as { lockedUntilUtc: Date }).lockedUntilUtc = new Date(Date.now() + 5000);
          await new Promise((resolve) => setTimeout(resolve, 3000));
          assert.equal(wire.leaseLost?.aborted, false);
        } else if (wire.messageId === 'lost') {
          await untilLost(wire);
        }
      });
      await vi.waitFor(
        () => {
          assert.equal(seen.abandoned.length, 1);
        },
        { timeout: 8000 },
      );
      await consumer.stop();
    } finally {
      inner._client = undefined;
    }
    testMatch.same(handled, ['behind', 'renewed', 'lost']);
    testMatch.same(seen.completed, ['behind', 'renewed']);
    testMatch.same(seen.abandoned, ['rest']);
  }, 15_000);

  test('[broker-t621] a clock ahead of the server by nearly the whole lock never stops a handler whose lock is renewed', async () => {
    // As the library renews: half of the time left before the end, at once below a second.
    for (const [lockMs, aheadMs] of [
      [5000, 3450],
      [60_000, 58_450],
      [5000, 1500],
    ] as const) {
      const message = messageOf('one', lockMs - aheadMs) as { lockedUntilUtc: Date };
      const { inner, seen, consume } = lockedBroker(
        `ahead-${String(lockMs)}-${String(aheadMs)}`,
        false,
        (n) => (n === 1 ? [message] : []),
      );
      let timer: ReturnType<typeof setTimeout> | undefined;
      const renew = (): void => {
        const leftMs = message.lockedUntilUtc.getTime() - Date.now();
        timer = setTimeout(
          () => {
            message.lockedUntilUtc = new Date(Date.now() - aheadMs + lockMs);
            renew();
          },
          leftMs < 1000 ? 0 : leftMs - Math.min(leftMs / 2, 10_000),
        );
      };
      renew();
      try {
        const consumer = await consume(async (_topic, wire) => {
          await new Promise((resolve) => setTimeout(resolve, 3500));
          assert.equal(wire.leaseLost?.aborted, false);
        });
        await vi.waitFor(
          () => {
            assert.equal(seen.completed.length + seen.abandoned.length, 1);
          },
          { timeout: 6000 },
        );
        await consumer.stop();
      } finally {
        clearTimeout(timer);
        inner._client = undefined;
      }
      testMatch.same(seen.completed, ['one'], `${String(lockMs)} ${String(aheadMs)}`);
    }
  }, 25_000);

  test('[broker-t620] a busy session is let go before the library stops renewing its lock; the renewal covers a whole batch', async () => {
    const real = Date.now.bind(Date);
    let aheadMs = 0;
    vi.spyOn(Date, 'now').mockImplementation(() => real() + aheadMs);
    let handled = 0;
    const handledAt: number[] = [];
    const { inner, seen, renewals, consume } = lockedBroker('long-session', true, (n) => {
      handledAt.push(handled);
      return n === 1 ? Array.from({ length: 25 }, (_v, i) => messageOf(String(i))) : [];
    });
    try {
      const consumer = await consume(() => {
        handled++;
        aheadMs += 4 * 60_000;
        return Promise.resolve();
      });
      await vi.waitFor(() => {
        assert.ok(seen.opened >= 2);
      });
      await consumer.stop();
    } finally {
      vi.restoreAllMocks();
      inner._client = undefined;
    }
    // Left after the batch in which its 30 minutes were over, with 15 messages still waiting.
    testMatch.same(handledAt.slice(0, 2), [0, 10]);
    assert.ok((renewals[0] ?? 0) >= 30 * 60_000 + 10 * 600_000, String(renewals[0]));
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
