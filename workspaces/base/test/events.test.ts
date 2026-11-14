import { afterEach, describe, expect, it } from 'vitest';
import {
  asl,
  CALL_REQUEST,
  callHandler,
  container,
  defineAslRules,
  DeveloperError,
  Field,
  Input,
  messaging,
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
  @Field('text')
  orderId!: string;

  @Field('integer')
  amount!: number;
}

const got: { data: unknown; message: BrokerMessage; correlationId: string | undefined }[] = [];
let failures = 0;

@Listener({ purpose: 'billing', retries: 1, retryDelayMs: 0 })
class OrderListener {
  @OnEvent('orders.order-created')
  @Input(OrderCreated)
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
  shipped(_data: unknown, ctx: HandlerContext): Promise<void> {
    calls.push({
      system: messaging.system,
      destination: messaging.destination,
      group: messaging.group,
      messageId: messaging.messageId,
      attempt: messaging.attempt,
      handler: callHandler.name,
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

describe('[5.1] listener', () => {
  it('[5.1.1] handles a message with its input, message and correlation id', async () => {
    const broker = await openMemory();
    await listeners.mount({ listeners: [OrderListener] });
    await asl.run(
      'test',
      () =>
        broker.publish('orders.order-created', { key: 'o-1', data: { orderId: 'o-1', amount: 1 } }),
      { correlationId: 'c-1' },
    );
    await broker.drain();
    expect(got).toHaveLength(1);
    expect(got[0]?.data).toBeInstanceOf(OrderCreated);
    expect(got[0]?.message.key).toBe('o-1');
    expect(got[0]?.correlationId).toBe('c-1');
  });

  it('[5.1.2] one group per class, the purpose from the options or the class name', async () => {
    await openMemory();
    await listeners.mount({ listeners: [OrderListener, AuditTrailListener] });
    const service = systemInfo.serviceName ?? 'service';
    expect(listeners.list().map((s) => s.group)).toEqual([
      `${service}.billing`,
      `${service}.audit-trail`,
    ]);
  });

  it('[5.1.3] a failing method is tried again, then its message goes to the dead letters', async () => {
    const broker = await openMemory();
    await listeners.mount({ listeners: [OrderListener] });
    await broker.publish('orders.order-failed', { data: {} });
    await broker.drain();
    expect(failures).toBe(2);
    expect(broker.native.get('orders.order-failed.dlq')).toHaveLength(1);
  });

  it('[5.1.4] data that does not pass its input goes to the dead letters without retries', async () => {
    const broker = await openMemory();
    await listeners.mount({ listeners: [OrderListener] });
    await broker.publish('orders.order-created', { data: { orderId: 'o-3', amount: 'many' } });
    await broker.drain();
    expect(got).toHaveLength(0);
    const [dead] = broker.native.get('orders.order-created.dlq') ?? [];
    expect(dead?.headers['dlq-attempts']).toBe('1');
  });

  it('[5.1.5] a listener class is a `listener` and is injectable', () => {
    expect(stereotypes.of(OrderListener)?.kind).toBe('listener');
    expect(container.get(OrderListener)).toBeInstanceOf(OrderListener);
  });

  it('[5.1.6] a missing broker stops the mount', async () => {
    await expect(listeners.mount({ listeners: [OrderListener] })).rejects.toThrow(DeveloperError);
  });

  it('[5.1.7] runs in the event context with its call fields, the message only in ctx', async () => {
    const broker = await openMemory();
    await listeners.mount({ listeners: [ShipmentListener] });
    await asl.run('test', () => broker.publish('orders.order-shipped', { data: {} }), {
      correlationId: 'c-7',
    });
    await broker.drain();
    const [group] = listeners.list().map((i) => i.group);
    expect(calls).toEqual([
      {
        system: 'memory',
        destination: 'orders.order-shipped',
        group,
        messageId: 'orders.order-shipped:0',
        attempt: 1,
        handler: expect.stringContaining('ShipmentListener.shipped') as unknown,
        inContext: false,
        inHandler: 'orders.order-shipped',
        correlationId: 'c-7',
      },
    ]);
  });

  it('[5.1.8] the headers of a message are the request of its caller, names in lower case', async () => {
    const broker = await openMemory();
    await listeners.mount({ listeners: [ShipmentListener] });
    await broker.publish('orders.order-shipped', {
      data: {},
      headers: { Authorization: 'Bearer t-1' },
    });
    await broker.drain();
    expect(calls[0]?.['authorization']).toBe('Bearer t-1');
  });
});

describe('[5.2] producer', () => {
  it('[5.2.1] publishes its data with the version, key and headers', async () => {
    const broker = await openMemory();
    await broker.ensureTopics(['orders.order-created']);
    await container
      .get(OrderProducer)
      .created({ orderId: 'o-2', amount: 2 }, { key: 'o-2', headers: { tenant: 't-1' } });
    const [sent] = broker.native.get('orders.order-created') ?? [];
    expect(JSON.parse(sent?.value ?? '')).toEqual({ orderId: 'o-2', amount: 2 });
    expect(sent?.key).toBe('o-2');
    expect(sent?.headers['data-version']).toBe('2');
    expect(sent?.headers['tenant']).toBe('t-1');
  });

  it('[5.2.2] data that does not pass its input is not sent', async () => {
    const broker = await openMemory();
    await expect(
      container
        .get(OrderProducer)
        .created({ orderId: 'o-4', amount: 'many' } as unknown as OrderCreated),
    ).rejects.toThrow(ValidationError);
    expect(broker.native.get('orders.order-created')).toBeUndefined();
  });

  it('[5.2.3] a producer class is a `producer`', () => {
    expect(stereotypes.of(OrderProducer)?.kind).toBe('producer');
  });

  it('[5.2.4] a @Publish method outside a producer throws', () => {
    expect(() => published()).toThrow(DeveloperError);
  });
});

describe('[5.3] propagation', () => {
  it('[5.3.1] the propagated context fields reach the listener, in the baggage header', async () => {
    const tenant = defineAslRules<{ tenantId: string }>('test.broker.Tenant', {
      tenantId: { type: 'text', propagate: true },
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
    expect(seen).toEqual(['t-9']);
    const [sent] = broker.native.get('tenants.tenant-seen') ?? [];
    expect(sent?.headers['baggage']).toBe('test.broker.Tenant.tenantId=%22t-9%22');
  });

  it('[5.3.2] a broker that does not trust baggage (the default) leaves its fields out', async () => {
    const tenant = defineAslRules<{ tenantId: string }>('test.broker.UntrustedTenant', {
      tenantId: { type: 'text', propagate: true },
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
    expect(sent?.headers['baggage']).toBe('test.broker.UntrustedTenant.tenantId=%22t-9%22');
    expect(seen).toEqual([undefined]);
  });
});
