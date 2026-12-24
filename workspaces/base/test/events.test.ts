import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  asl,
  CALL_REQUEST,
  callHandler,
  config,
  container,
  defineAslRules,
  DeveloperError,
  Field,
  Fqn,
  Input,
  packageAssets,
  typeRecords,
  messaging,
  NoInput,
  Output,
  stereotypes,
  systemInfo,
  ValidationError,
  type HandlerContext,
} from '@leyyo/core';
import {
  brokers,
  EVENT_MESSAGE,
  Listener,
  listeners,
  OnEvent,
  Producer,
  Publish,
  published,
  type BrokerMessage,
  type ProduceOptions,
} from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';
import { openMemory } from './fixtures/support.ts';

class OrderCreated {
  @Field('leyyo.core.PlainText')
  orderId!: string;

  @Field('leyyo.core.Integer')
  amount!: number;
}

const got: { data: unknown; message: BrokerMessage; correlationId: string | undefined }[] = [];
let failures = 0;

@Listener({ purpose: 'billing', retries: 1, retryDelayMs: 0 })
class OrderListener {
  @OnEvent('orders.order-created')
  @Input(OrderCreated)
  @Output('undefined')
  created(data: OrderCreated, ctx: HandlerContext): Promise<void> {
    got.push({ data, message: ctx.get(EVENT_MESSAGE), correlationId: asl.correlationId });
    return Promise.resolve();
  }

  @OnEvent('orders.order-failed')
  failed(): Promise<void> {
    failures++;
    return Promise.reject(new Error('boom'));
  }
}

@Listener({ retries: 0 })
class AuditTrailListener {
  @OnEvent('audits.entry-written')
  written(): Promise<void> {
    return Promise.resolve();
  }
}

const calls: Record<string, unknown>[] = [];

@Listener({ purpose: 'shipping' })
class ShipmentListener {
  @OnEvent('orders.order-shipped')
  @NoInput()
  shipped(_input: undefined, ctx: HandlerContext): Promise<void> {
    calls.push({
      system: messaging.system,
      destination: messaging.destination,
      group: messaging.group,
      messageId: messaging.messageId,
      attempt: messaging.attempt,
      handler: callHandler.name,
      source: callHandler.source,
      inContext: asl.find(EVENT_MESSAGE) !== undefined,
      inHandler: ctx.find(EVENT_MESSAGE)?.topic,
      authorization: ctx.find(CALL_REQUEST)?.headers['authorization'],
      correlationId: asl.correlationId,
    });
    return Promise.resolve();
  }
}

@Producer()
class OrderProducer {
  @Publish('orders.order-created', { dataVersion: 2 })
  @Input(OrderCreated)
  created(data: OrderCreated, options?: ProduceOptions): Promise<void> {
    return published(data, options);
  }
}

afterEach(async () => {
  await listeners.stop();
  listeners.$testReset();
  brokers.$testReset();
  got.length = 0;
  calls.length = 0;
  failures = 0;
});

describe('listener', () => {
  test('[broker-t115] handles a message with its input, message and correlation id', async () => {
    const broker = await openMemory();
    await listeners.mount({ listeners: [OrderListener] });
    await asl.run(
      'test',
      () =>
        broker.publish('orders.order-created', { key: 'o-1', data: { orderId: 'o-1', amount: 1 } }),
      { correlationId: 'c-1' },
    );
    await broker.drain();
    assert.equal(got.length, 1);
    assert.ok(got[0]?.data instanceof OrderCreated);
    assert.equal(got[0].message.key, 'o-1');
    assert.equal(got[0].correlationId, 'c-1');
  });

  test('[broker-t116] one group per class, the purpose from the options or the class name', async () => {
    await openMemory();
    await listeners.mount({ listeners: [OrderListener, AuditTrailListener] });
    const service = systemInfo.serviceName ?? 'service';
    testMatch.same(
      listeners.list().map((s) => s.group),
      [`${service}.billing`, `${service}.audit-trail`],
    );
  });

  test('[broker-t117] a failing method is tried again, then its message goes to the dead letters', async () => {
    const broker = await openMemory();
    await listeners.mount({ listeners: [OrderListener] });
    await broker.publish('orders.order-failed', { data: {} });
    await broker.drain();
    assert.equal(failures, 2);
    assert.equal(broker.native.get('orders.order-failed.dlq')?.length, 1);
  });

  test('[broker-t292] the dead-letter step logs in the event context of its message', async () => {
    const broker = await openMemory();
    await listeners.mount({ listeners: [OrderListener] });
    const printed: string[] = [];
    const spies = (['log', 'warn', 'error'] as const).map((k) =>
      vi.spyOn(console, k).mockImplementation((text: unknown) => {
        printed.push(String(text));
      }),
    );
    onTestFinished(() => {
      for (const spy of spies) {
        spy.mockRestore();
      }
    });
    await asl.run('test', () => broker.publish('orders.order-failed', { data: {} }), {
      correlationId: 'c-dlq',
    });
    await broker.drain();
    await testTool.flush();
    const line = printed.find((p) => p.includes('a message goes to the dead letters'));
    const parsed = JSON.parse(line ?? '{}') as {
      context?: Record<string, unknown>;
      attributes?: Record<string, unknown>;
    };
    testMatch.like(parsed, {
      context: { kind: 'event', correlationId: 'c-dlq' },
      attributes: { 'messaging.destination.name': 'orders.order-failed' },
    });
  });

  test('[broker-t118] data that does not pass its input goes to the dead letters without retries', async () => {
    const broker = await openMemory();
    await listeners.mount({ listeners: [OrderListener] });
    await broker.publish('orders.order-created', { data: { orderId: 'o-3', amount: 'many' } });
    await broker.drain();
    assert.equal(got.length, 0);
    const [dead] = broker.native.get('orders.order-created.dlq') ?? [];
    assert.equal(dead?.headers['dlq-attempts'], '1');
  });

  test('[broker-t119] a listener class is a `listener` and is injectable', () => {
    assert.equal(stereotypes.of(OrderListener)?.kind, 'listener');
    assert.ok(container.get(OrderListener) instanceof OrderListener);
  });

  test('[broker-t120] a missing broker stops the mount', async () => {
    await assert.rejects(listeners.mount({ listeners: [OrderListener] }), DeveloperError);
  });

  test('[broker-t121] runs in the event context with its call fields, the message only in ctx', async () => {
    const broker = await openMemory();
    await listeners.mount({ listeners: [ShipmentListener] });
    await asl.run('test', () => broker.publish('orders.order-shipped', { data: {} }), {
      correlationId: 'c-7',
    });
    await broker.drain();
    const [group] = listeners.list().map((i) => i.group);
    testMatch.same(calls, [
      {
        system: 'memory',
        destination: 'orders.order-shipped',
        group,
        messageId: 'orders.order-shipped:0',
        attempt: 1,
        handler: testMatch.text('ShipmentListener.shipped'),
        source: 'orders.order-shipped',
        inContext: false,
        inHandler: 'orders.order-shipped',
        correlationId: 'c-7',
      },
    ]);
  });

  test('[broker-t122] the headers of a message are the request of its caller, names in lower case', async () => {
    const broker = await openMemory();
    await listeners.mount({ listeners: [ShipmentListener] });
    await broker.publish('orders.order-shipped', {
      data: {},
      headers: { Authorization: 'Bearer t-1' },
    });
    await broker.drain();
    assert.equal(calls[0]?.['authorization'], 'Bearer t-1');
  });
});

describe('producer', () => {
  test('[broker-t123] publishes its data with the version, key and headers', async () => {
    const broker = await openMemory();
    await broker.ensureTopics(['orders.order-created']);
    await container
      .get(OrderProducer)
      .created({ orderId: 'o-2', amount: 2 }, { key: 'o-2', headers: { tenant: 't-1' } });
    const [sent] = broker.native.get('orders.order-created') ?? [];
    testMatch.same(JSON.parse(String(sent?.value ?? '')), { orderId: 'o-2', amount: 2 });
    assert.equal(sent?.key, 'o-2');
    assert.equal(sent.headers['data-version'], '2');
    assert.equal(sent.headers['tenant'], 't-1');
  });

  test('[broker-t124] data that does not pass its input is not sent', async () => {
    const broker = await openMemory();
    await assert.rejects(
      container
        .get(OrderProducer)
        .created({ orderId: 'o-4', amount: 'many' } as unknown as OrderCreated),
      ValidationError,
    );
    assert.equal(broker.native.get('orders.order-created'), undefined);
  });

  test('[broker-t291] without @Input the data is checked against the recorded input of types.json', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'leyyo-producer-'));
    onTestFinished(() => {
      packageAssets.$testReset();
      typeRecords.$testReset();
      rmSync(dir, { recursive: true, force: true });
    });
    mkdirSync(join(dir, 'leyyo'));
    writeFileSync(
      join(dir, 'leyyo', 'types.json'),
      JSON.stringify({
        version: 1,
        package: { name: 'app' },
        types: { 'brokertest.BikeRented': { fields: { hours: { type: 'number' } } } },
        handlers: { 'brokertest.RentalProducer.rented': { input: 'brokertest.BikeRented' } },
      }),
    );
    packageAssets.useAppDir(dir);
    typeRecords.$testReset();
    @Producer()
    @Fqn('brokertest.RentalProducer')
    class RentalProducer {
      @Publish('rentals.bike-rented')
      rented(data: { hours: number }, options?: ProduceOptions): Promise<void> {
        return published(data, options);
      }
    }
    const broker = await openMemory();
    await broker.ensureTopics(['rentals.bike-rented']);
    const producer = new RentalProducer();
    await assert.rejects(
      producer.rented({ hours: 'many' } as unknown as { hours: number }),
      ValidationError,
    );
    assert.equal(broker.native.get('rentals.bike-rented')?.length ?? 0, 0);
    await producer.rented({ hours: 2 });
    assert.equal(broker.native.get('rentals.bike-rented')?.length, 1);
  });

  test('[broker-t125] a producer class is a `producer`', () => {
    assert.equal(stereotypes.of(OrderProducer)?.kind, 'producer');
  });

  test('[broker-t126] a @Publish method outside a producer throws', () => {
    assert.throws(() => published(), DeveloperError);
  });
});

describe('propagation', () => {
  test('[broker-t127] the propagated context fields reach the listener, in the baggage header', async () => {
    const tenant = defineAslRules<{ tenantId: string }>('test.broker.Tenant', {
      tenantId: { type: 'leyyo.core.PlainText', propagate: true, maxLength: 64 },
    });
    const broker = BrokerMemory.create().configure({ isBaggageTrusted: true }).attach();
    await broker.connect();
    const seen: (string | undefined)[] = [];
    await broker.subscribe({
      topics: 'tenants.tenant-seen',
      purpose: 'propagation',
      fromBeginning: true,
      handler: () => {
        seen.push(tenant.tenantId);
        return Promise.resolve();
      },
    });
    await asl.run('test', async () => {
      tenant.set('tenantId', 't-9');
      await broker.publish('tenants.tenant-seen', { data: 1 });
    });
    await broker.drain();
    testMatch.same(seen, ['t-9']);
    const [sent] = broker.native.get('tenants.tenant-seen') ?? [];
    assert.equal(sent?.headers['baggage'], 'test.broker.Tenant.tenantId=%22t-9%22');
  });

  test('[broker-t128] a broker that does not trust baggage (the default) leaves its fields out', async () => {
    const tenant = defineAslRules<{ tenantId: string }>('test.broker.UntrustedTenant', {
      tenantId: { type: 'leyyo.core.PlainText', propagate: true, maxLength: 64 },
    });
    const broker = await openMemory();
    const seen: (string | undefined)[] = [];
    await broker.subscribe({
      topics: 'tenants.tenant-forged',
      purpose: 'untrusted-baggage',
      fromBeginning: true,
      handler: () => {
        seen.push(tenant.tenantId);
        return Promise.resolve();
      },
    });
    await asl.run('test', async () => {
      tenant.set('tenantId', 't-9');
      await broker.publish('tenants.tenant-forged', { data: 1 });
    });
    await broker.drain();
    const [sent] = broker.native.get('tenants.tenant-forged') ?? [];
    assert.equal(sent?.headers['baggage'], 'test.broker.UntrustedTenant.tenantId=%22t-9%22');
    testMatch.same(seen, [undefined]);
  });

  test('[broker-t129] without a setting of the broker, PROPAGATION_TRUSTED_KINDS decides by the listener kind', async () => {
    const tenant = defineAslRules<{ tenantId: string }>('test.broker.KindTenant', {
      tenantId: { type: 'leyyo.core.PlainText', propagate: true, maxLength: 64 },
    });
    const broker = await openMemory();
    const seen: (string | undefined)[] = [];
    await broker.subscribe({
      topics: 'tenants.tenant-kind',
      purpose: 'kind-baggage',
      fromBeginning: true,
      handler: () => {
        seen.push(tenant.tenantId);
        return Promise.resolve();
      },
    });
    try {
      for (const kinds of ['grpc;event', 'grpc']) {
        config.$testReset();
        config.load({ sources: [testTool.source({ PROPAGATION_TRUSTED_KINDS: kinds }, 'env')] });
        await asl.run('test', async () => {
          tenant.set('tenantId', 't-9');
          await broker.publish('tenants.tenant-kind', { data: 1 });
        });
        await broker.drain();
      }
    } finally {
      config.$testReset();
    }
    testMatch.same(seen, ['t-9', undefined]);
  });
});
