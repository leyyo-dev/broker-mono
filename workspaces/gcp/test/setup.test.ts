import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { EventEmitter } from 'node:events';
import { config, DeveloperError, envSource, registry, Sealed, stereotypes } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  BrokerAuthenticationError,
  BrokerMessageTooLargeError,
  BrokerQuotaError,
  brokers,
  BrokerTimeoutError,
  BrokerUnavailableError,
} from '@leyyo/broker';
import { BROKER_GCP_CONFIG, BrokerGcp, BrokerGcpConfig } from '@leyyo/broker-gcp';
import { gcpCredentials } from '@leyyo/cloud-gcp';
import { PubSub } from '@google-cloud/pubsub';

afterEach(() => {
  brokers.$testReset();
  config.$testReset();
  vi.unstubAllEnvs();
});

describe('setup without Google Cloud', () => {
  test('[broker-t185] the client does not exist before connecting', () => {
    const broker = BrokerGcp.create('early').configure({}).attach();
    assert.equal(broker.isConnected, false);
    assert.throws(() => broker.native, testMatch.error({ code: 'leyyo.broker.not-open' }));
  });

  test('[broker-t186] each setup method is called once', () => {
    const setup = BrokerGcp.create('twice').configure({ projectId: 'acme' });
    assert.throws(() => setup.configure({ projectId: 'other' }), DeveloperError);
  });
});

describe('names', () => {
  test('[broker-t187] a subscription is named after its group and topic', () => {
    assert.equal(
      BrokerGcp.subscriptionOf('orders-service.billing', 'orders.order-created'),
      'orders-service.billing--orders.order-created',
    );
  });

  test('[broker-t188] a long subscription name ends with a hash and stays within 255', () => {
    const name = BrokerGcp.subscriptionOf(`svc.${'p'.repeat(200)}`, `a.${'b'.repeat(100)}`);
    assert.equal(name.length, 255);
    assert.match(name, /-[0-9a-f]{8}$/);
  });
});

describe('stereotype', () => {
  test('[broker-t189] an attached Pub/Sub broker is a `broker:gcp-pubsub`', () => {
    const broker = BrokerGcp.create('typed').configure({}).attach();
    assert.equal(stereotypes.of(broker)?.kind, 'broker');
    assert.equal(stereotypes.of(broker)?.sub, 'gcp-pubsub');
  });
});

describe('config', () => {
  test('[broker-t190] the client variables are aliases of BROKER_GCP_*', () => {
    // The key itself would win over its alias.
    vi.stubEnv('BROKER_GCP_EMULATOR_HOST', undefined);
    vi.stubEnv('GOOGLE_CLOUD_PROJECT', 'from-alias');
    vi.stubEnv('PUBSUB_EMULATOR_HOST', 'localhost:1');
    vi.stubEnv('BROKER_GCP_PROJECT_ID', 'acme');
    const main = BrokerGcp.create().configure(BROKER_GCP_CONFIG).attach();
    config.load({ sources: [envSource()] });
    testMatch.like(main.$leyyo.options(), {
      projectId: 'acme',
      emulatorHost: 'localhost:1',
    });
  });

  test('[broker-t191] the credential fields of @leyyo/cloud-gcp are read under BROKER_GCP_*', () => {
    vi.stubEnv('BROKER_GCP_EMULATOR_HOST', undefined);
    vi.stubEnv('PUBSUB_EMULATOR_HOST', undefined);
    vi.stubEnv('BROKER_GCP_IMPERSONATE_SERVICE_ACCOUNT', 'events@acme.iam.gserviceaccount.com');
    const main = BrokerGcp.create().configure(BROKER_GCP_CONFIG).attach();
    config.load({ sources: [envSource()] });
    testMatch.like(main.$leyyo.options(), {
      impersonateServiceAccount: 'events@acme.iam.gserviceaccount.com',
    });
  });

  test('[broker-t192] the auth client of @leyyo/cloud-gcp only with a source, never over .native(...) or on the emulator', async () => {
    vi.stubEnv('PUBSUB_EMULATOR_HOST', undefined);
    const authClient = { fake: 'client' };
    const authOf = vi
      .spyOn(gcpCredentials, 'authOf')
      .mockResolvedValue({ getClient: () => Promise.resolve(authClient) } as never);
    const getTopics = vi.spyOn(PubSub.prototype, 'getTopics').mockResolvedValue([[]] as never);
    const json = JSON.stringify({ type: 'service_account' });
    const authOfBroker = async (broker: BrokerGcp): Promise<unknown> => {
      await broker.connect();
      const options = (broker.native as unknown as { options: Record<string, unknown> }).options;
      await broker.close();
      return options['authClient'];
    };
    try {
      assert.equal(
        await authOfBroker(
          BrokerGcp.create('source').configure({ projectId: 'p', credentialsJson: json }).attach(),
        ),
        authClient,
      );
      assert.equal(
        await authOfBroker(BrokerGcp.create('none').configure({ projectId: 'p' }).attach()),
        undefined,
      );
      assert.deepEqual(
        await authOfBroker(
          BrokerGcp.create('native')
            .configure({ projectId: 'p', credentialsJson: json })
            .native({ authClient: { own: 'client' } as never })
            .attach(),
        ),
        { own: 'client' },
      );
      assert.equal(
        await authOfBroker(
          BrokerGcp.create('emulator')
            .configure({ projectId: 'p', credentialsJson: json, emulatorHost: 'localhost:1' })
            .attach(),
        ),
        undefined,
      );
      assert.equal(authOf.mock.calls.length, 1);
    } finally {
      authOf.mockRestore();
      getTopics.mockRestore();
    }
  });

  test('[broker-t193] a credentials JSON that is not an object fails at connect', async () => {
    vi.stubEnv('PUBSUB_EMULATOR_HOST', undefined);
    const broker = BrokerGcp.create('bad-json')
      .configure({ projectId: 'p', credentialsJson: '{"private_key": ' })
      .attach();
    const error = await testTool.rejectionOf(broker.connect());
    assert.ok(error instanceof DeveloperError);
    assert.equal(error.code, 'leyyo.cloud.gcp.invalid-credentials');
  });
});

test('[broker-t425] Google Pub/Sub prepares subscriptions before opening a message stream', async () => {
  const broker = BrokerGcp.create('activation').configure({ projectId: 'local' }).attach();
  const subscription = new EventEmitter();
  Object.assign(subscription, { close: () => Promise.resolve() });
  const createSubscription = vi.fn(() => Promise.resolve());
  const inner = broker as unknown as {
    _client: unknown;
    consume: (options: object) => Promise<{ stop: () => Promise<void> }>;
  };
  inner._client = { createSubscription, subscription: () => subscription };
  const outcome = Promise.withResolvers<boolean>();
  const subscribe = (activationOutcome: Promise<boolean>) =>
    inner.consume({
      group: 'billing.invoices',
      topics: ['orders.order-created'],
      fromBeginning: false,
      isBroadcast: false,
      activationOutcome,
      onMessage: () => Promise.resolve(),
    });
  try {
    const rejected = await subscribe(Promise.resolve(false));
    assert.equal(createSubscription.mock.calls.length, 1);
    await rejected.stop();
    assert.equal(subscription.listenerCount('message'), 0);

    const consumer = await subscribe(outcome.promise);
    try {
      assert.equal(subscription.listenerCount('message'), 0);
      outcome.resolve(true);
      await vi.waitFor(() => {
        assert.equal(subscription.listenerCount('message'), 1);
      });
    } finally {
      await consumer.stop();
    }
  } finally {
    outcome.resolve(false);
    inner._client = undefined;
  }
});

describe('stopping', () => {
  test('[broker-t194] a stop lets the message in hand finish and acknowledges it, never hands it out again', async () => {
    const broker = BrokerGcp.create('stopping').configure({ projectId: 'local' }).attach();
    const events = new Map<string, (value: unknown) => void>();
    const acks: string[] = [];
    let closeOptions: { behavior?: string } | undefined;
    let isHandled = false;
    const subscription = {
      on: (event: string, listener: (value: unknown) => void) => {
        events.set(event, listener);
      },
      // Like the library: NACK (its default) gives back what is in hand, WAIT waits for it.
      close: async () => {
        if (closeOptions?.behavior !== 'WAIT') {
          acks.push(isHandled ? 'ack' : 'nack');
          return;
        }
        await vi.waitFor(() => {
          assert.equal(isHandled, true);
        });
      },
    };
    const inner = broker as unknown as {
      _client: unknown;
      consume: (options: object) => Promise<{ stop: () => Promise<void> }>;
    };
    inner._client = {
      createSubscription: () => Promise.resolve(),
      subscription: (_name: string, options: { closeOptions?: { behavior?: string } }) => {
        closeOptions = options.closeOptions;
        return subscription;
      },
    };
    try {
      const consumer = await inner.consume({
        group: 'billing.invoices',
        topics: ['orders.order-created'],
        fromBeginning: false,
        isBroadcast: false,
        onMessage: async () => {
          await testTool.settle(50);
          isHandled = true;
        },
      });
      events.get('message')?.({
        id: '1',
        attributes: {},
        data: Buffer.from('1'),
        ack: () => void acks.push('ack'),
        nack: () => void acks.push('nack'),
      });
      await consumer.stop();
    } finally {
      inner._client = undefined;
    }
    assert.equal(closeOptions?.behavior, 'WAIT');
    testMatch.same(acks, ['ack']);
  });

  test('[broker-t290] a stop gives back the messages queued behind the one in hand (NACK); that one finishes', async () => {
    const broker = BrokerGcp.create('stop-queued')
      .configure({ projectId: 'local', concurrency: 3 })
      .attach();
    const events = new Map<string, (value: unknown) => void>();
    const settled: string[] = [];
    const subscription = {
      on: (event: string, listener: (value: unknown) => void) => {
        events.set(event, listener);
      },
      close: () => Promise.resolve(),
    };
    const inner = broker as unknown as {
      _client: unknown;
      consume: (options: object) => Promise<{ stop: () => Promise<void> }>;
    };
    inner._client = {
      createSubscription: () => Promise.resolve(),
      subscription: () => subscription,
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
      for (const id of ['1', '2', '3']) {
        events.get('message')?.({
          id,
          attributes: {},
          data: Buffer.from('1'),
          ack: () => void settled.push(`ack-${id}`),
          nack: () => void settled.push(`nack-${id}`),
        });
      }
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
    testMatch.same(settled, ['ack-1', 'nack-2', 'nack-3']);
  });

  test('[broker-t405] the library holds no message back: every one is handed over at once, so a stop never waits for one held there', async () => {
    const broker = BrokerGcp.create('no-excess')
      .configure({ projectId: 'local', concurrency: 4 })
      .attach();
    let flowControl: { maxMessages?: number; allowExcessMessages?: boolean } | undefined;
    const inner = broker as unknown as {
      _client: unknown;
      consume: (options: object) => Promise<{ stop: () => Promise<void> }>;
    };
    inner._client = {
      createSubscription: () => Promise.resolve(),
      subscription: (_name: string, options: { flowControl?: typeof flowControl }) => {
        flowControl = options.flowControl;
        return { on: () => undefined, close: () => Promise.resolve() };
      },
    };
    try {
      const consumer = await inner.consume({
        group: 'billing.invoices',
        topics: ['orders.order-created'],
        fromBeginning: false,
        isBroadcast: false,
        onMessage: () => Promise.resolve(),
      });
      await consumer.stop();
    } finally {
      inner._client = undefined;
    }
    testMatch.same(flowControl, { maxMessages: 4, allowExcessMessages: true });
  });
});

describe('sealed fields', () => {
  test('[broker-t195] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
    const sealed = registry
      .decoratorsOf(BrokerGcpConfig, { def: registry.get(Sealed) })
      .map((e) => e.member)
      .sort();
    testMatch.same(sealed, [
      'credentialsJson',
      'emulatorHost',
      'eventLedger',
      'impersonateServiceAccount',
      'insecure',
      'ordering',
      'projectId',
    ]);
  });
});

describe('a subscription that closes', () => {
  /** A subscription of the library: its events, and how often it was opened and closed. */
  const fakeSubscription = () => {
    const events = new Map<string, (value?: unknown) => void>();
    const counts = { open: 0, close: 0 };
    return {
      events,
      counts,
      subscription: {
        on: (event: string, listener: (value?: unknown) => void) => {
          events.set(event, listener);
        },
        open: () => {
          counts.open++;
        },
        close: () => {
          counts.close++;
          // Like the library: its own close also ends in `close`.
          events.get('close')?.();
          return Promise.resolve();
        },
        delete: () => Promise.resolve(),
      },
    };
  };

  test('[broker-t196] a subscription the server ended (deleted, expired, denied) is created and opened again', async () => {
    vi.useFakeTimers();
    const broker = BrokerGcp.create('reopening').configure({ projectId: 'local' }).attach();
    const fake = fakeSubscription();
    const created: { name: string; settings: { expirationPolicy?: unknown } }[] = [];
    const inner = broker as unknown as {
      _client: unknown;
      consume: (options: object) => Promise<{ stop: () => Promise<void> }>;
    };
    inner._client = {
      createSubscription: (_topic: string, name: string, settings: object) => {
        created.push({ name, settings });
        return Promise.resolve();
      },
      subscription: () => fake.subscription,
    };
    try {
      const consumer = await inner.consume({
        group: 'billing.invoices.pod-1',
        topics: ['orders.order-created'],
        fromBeginning: false,
        isBroadcast: true,
        onMessage: () => Promise.resolve(),
      });
      assert.equal(created.length, 1);
      // The stream ended with NOT_FOUND: the library reports it, then closes the subscription.
      fake.events.get('error')?.(Object.assign(new Error('NOT_FOUND'), { code: 5 }));
      fake.events.get('close')?.();
      assert.equal(fake.counts.open, 0);
      // 1 s, spread by 20 % at most.
      await vi.advanceTimersByTimeAsync(1200);
      assert.equal(created.length, 2);
      assert.equal(created[1]?.name, 'billing.invoices.pod-1--orders.order-created');
      assert.notEqual(created[1].settings.expirationPolicy, undefined);
      assert.equal(fake.counts.open, 1);
      // Closed again before a message came: the wait grows (2 s, spread by 20 % at most).
      fake.events.get('close')?.();
      await vi.advanceTimersByTimeAsync(1500);
      assert.equal(fake.counts.open, 1);
      await vi.advanceTimersByTimeAsync(900);
      assert.equal(fake.counts.open, 2);
      await consumer.stop();
    } finally {
      inner._client = undefined;
      vi.useRealTimers();
    }
  });

  test('[broker-t197] the close of a stop opens nothing again', async () => {
    vi.useFakeTimers();
    const broker = BrokerGcp.create('stopped').configure({ projectId: 'local' }).attach();
    const fake = fakeSubscription();
    let creates = 0;
    const inner = broker as unknown as {
      _client: unknown;
      consume: (options: object) => Promise<{ stop: () => Promise<void> }>;
    };
    inner._client = {
      createSubscription: () => {
        creates++;
        return Promise.resolve();
      },
      subscription: () => fake.subscription,
    };
    try {
      const consumer = await inner.consume({
        group: 'billing.invoices',
        topics: ['orders.order-created'],
        fromBeginning: false,
        isBroadcast: false,
        onMessage: () => Promise.resolve(),
      });
      await consumer.stop();
      await vi.advanceTimersByTimeAsync(60_000);
      assert.equal(fake.counts.close, 1);
      assert.equal(fake.counts.open, 0);
      assert.equal(creates, 1);
    } finally {
      inner._client = undefined;
      vi.useRealTimers();
    }
  });
});

describe('failures of Pub/Sub', () => {
  test('[broker-t198] RESOURCE_EXHAUSTED, DEADLINE_EXCEEDED and a message too large fail the call only', () => {
    const broker = BrokerGcp.create('limits').configure({}).attach();
    const map = (e: unknown): unknown =>
      (broker as unknown as { mapError(e: unknown, op: string): unknown }).mapError(e, 'publish');
    const failure = (code: number, message = 'failed'): Error =>
      Object.assign(new Error(message), { code });
    const busy = map(failure(8));
    assert.ok(busy instanceof BrokerQuotaError);
    assert.equal(busy.params['$status'], 429);
    assert.ok(map(failure(4)) instanceof BrokerTimeoutError);
    assert.ok(
      map(failure(3, 'Request payload size exceeds the limit: 10485760 bytes.')) instanceof
        BrokerMessageTooLargeError,
    );
    assert.ok(map(failure(3, 'Invalid resource name')) instanceof BrokerUnavailableError);
    assert.ok(map(failure(14)) instanceof BrokerUnavailableError);
  });
});

describe('the health check and refused grants', () => {
  test('[broker-t199] the health check asks for one topic; PERMISSION_DENIED and UNAUTHENTICATED are BrokerAuthenticationError', async () => {
    const broker = BrokerGcp.create('pinged').configure({}).attach();
    const inner = broker as unknown as { _client: unknown };
    const asked: unknown[] = [];
    inner._client = {
      getTopics: (options: unknown) => {
        asked.push(options);
        return Promise.resolve([[]]);
      },
    };
    try {
      await broker.ping();
      testMatch.same(asked, [{ pageSize: 1, autoPaginate: false }]);
    } finally {
      inner._client = undefined;
    }
    const map = (e: unknown): unknown =>
      (broker as unknown as { mapError(e: unknown, op: string): unknown }).mapError(e, 'publish');
    for (const code of [7, 16]) {
      assert.ok(
        map(Object.assign(new Error('refused'), { code })) instanceof BrokerAuthenticationError,
        String(code),
      );
    }
  });

  test('[broker-t200] the publishers of the topics are bounded by maxTopics; an evicted one is flushed', async () => {
    const broker = BrokerGcp.create('bounded').configure({ maxTopics: 2 }).attach();
    const inner = broker as unknown as { _client: unknown; _topicOf(topic: string): unknown };
    const flushed: string[] = [];
    inner._client = {
      topic: (name: string) => ({
        name,
        flush: () => {
          flushed.push(name);
          return Promise.resolve();
        },
      }),
    };
    try {
      inner._topicOf('orders.order-created');
      inner._topicOf('orders.order-paid');
      inner._topicOf('orders.order-created');
      inner._topicOf('orders.order-sent');
      await testTool.settle(5);
      testMatch.same(flushed, ['orders.order-paid']);
    } finally {
      inner._client = undefined;
    }
  });
});

describe('long tries', () => {
  test('[broker-t201] the deadline of a message is extended past every try of it; the defaults keep 60 minutes', async () => {
    const broker = BrokerGcp.create('patient').configure({ projectId: 'local' }).attach();
    const given: { maxExtensionTime?: { totalOf(unit: 'millisecond'): number } }[] = [];
    const inner = broker as unknown as {
      _client: unknown;
      consume: (options: object) => Promise<{ stop: () => Promise<void> }>;
    };
    inner._client = {
      createSubscription: () => Promise.resolve(),
      subscription: (_name: string, options: (typeof given)[number]) => {
        given.push(options);
        return { on: () => undefined, close: () => Promise.resolve() };
      },
    };
    try {
      for (const maxHandlingMs of [259_000, 6 * 3_600_000]) {
        const consumer = await inner.consume({
          group: 'billing.invoices',
          topics: ['orders.order-created'],
          fromBeginning: false,
          isBroadcast: false,
          maxHandlingMs,
          onMessage: () => Promise.resolve(),
        });
        await consumer.stop();
      }
      assert.equal(given[0]?.maxExtensionTime?.totalOf('millisecond'), 3_600_000);
      assert.equal(given[1]?.maxExtensionTime?.totalOf('millisecond'), 6 * 3_600_000 + 60_000);
    } finally {
      inner._client = undefined;
    }
  });
});

describe('messages that cannot be settled', () => {
  test('[broker-t202] a message whose nack throws is logged; the next one is still handled, nothing is unhandled', async () => {
    const broker = BrokerGcp.create('settling').configure({ projectId: 'acme' }).attach();
    const inner = broker as unknown as {
      _listen(
        subscription: EventEmitter,
        name: string,
        topic: string,
        options: object,
        stopping: AbortSignal,
      ): { drain(): Promise<void> };
    };
    const subscription = new EventEmitter();
    const handled: string[] = [];
    const chain = inner._listen(
      subscription,
      'billing_invoices',
      'orders.order-placed',
      {
        group: 'billing.invoices',
        onMessage: (_topic: string, wire: { value: string }) => {
          handled.push(wire.value);
          return wire.value === 'first'
            ? Promise.reject(new Error('not handled'))
            : Promise.resolve();
        },
      },
      new AbortController().signal,
    );
    const message = (value: string) => ({
      id: value,
      attributes: {},
      data: Buffer.from(value),
      ack: () => undefined,
      // The stream closed under it: the client throws at once.
      nack: () => {
        throw new Error('the subscription is closed');
      },
    });
    const unhandled: unknown[] = [];
    const onUnhandled = (e: unknown): void => void unhandled.push(e);
    process.on('unhandledRejection', onUnhandled);
    try {
      subscription.emit('message', message('first'));
      subscription.emit('message', message('second'));
      await chain.drain();
      await testTool.settle(10);
      testMatch.same(handled, ['first', 'second']);
      testMatch.same(unhandled, []);
    } finally {
      process.off('unhandledRejection', onUnhandled);
    }
  });
});
