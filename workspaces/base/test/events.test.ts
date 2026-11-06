import { afterEach, describe, expect, it } from 'vitest';
import {
  asl,
  container,
  DeveloperError,
  Field,
  Input,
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
import { MemoryBroker } from '@leyyo/broker/testing';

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

@Producer()
class OrderProducer {
  @Publish('orders.order-created', { dataVersion: 2 })
  @Input(OrderCreated)
  created(data: OrderCreated, options?: ProduceOptions): Promise<void> {
    return published(data, options);
  }
}

/** A connected memory broker named `default`. */
async function open(): Promise<MemoryBroker> {
  const broker = MemoryBroker.create().attach();
  await broker.connect();
  return broker;
}

afterEach(async () => {
  await listeners.stop();
  listeners.$testReset();
  brokers.$testReset();
  got.length = 0;
  failures = 0;
});

describe('[5.1] listener', () => {
  it('[5.1.1] handles a message with its input, message and correlation id', async () => {
    const broker = await open();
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
    await open();
    await listeners.mount({ listeners: [OrderListener, AuditTrailListener] });
    const service = systemInfo.serviceName ?? 'service';
    expect(listeners.list().map((s) => s.group)).toEqual([
      `${service}.billing`,
      `${service}.audit-trail`,
    ]);
  });

  it('[5.1.3] a failing method is tried again, then its message goes to the dead letters', async () => {
    const broker = await open();
    await listeners.mount({ listeners: [OrderListener] });
    await broker.publish('orders.order-failed', { data: {} });
    await broker.drain();
    expect(failures).toBe(2);
    expect(broker.native.get('orders.order-failed.dlq')).toHaveLength(1);
  });

  it('[5.1.4] data that does not pass its input goes to the dead letters without retries', async () => {
    const broker = await open();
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
});

describe('[5.2] producer', () => {
  it('[5.2.1] publishes its data with the version, key and headers', async () => {
    const broker = await open();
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
    const broker = await open();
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
