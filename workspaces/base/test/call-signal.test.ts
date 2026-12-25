import { afterEach, describe, onTestFinished, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  callSignal,
  HandlerTimeoutError,
  logger,
  Output,
  RawInput,
  type HandlerContext,
} from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import {
  BrokerHost,
  brokers,
  BrokerUnavailableError,
  EVENT_MESSAGE,
  Listener,
  listeners,
  OnEvent,
  type BrokerMessage,
} from '@leyyo/broker';
import { RefusingBroker } from './fixtures/support.ts';

const TOPIC = 'orders.order-paid';

/** What one run of a handler saw: the signal an outgoing call takes, and the message's own. */
interface Seen {
  readonly call: AbortSignal;
  readonly own: AbortSignal;
}

const seen: Seen[] = [];
let gate = Promise.withResolvers<undefined>();

/** A handler that ignores its signal until `gate` opens, as a payment in flight. */
function pay(message: BrokerMessage): Promise<void> {
  const call = callSignal.signal;
  assert.ok(call !== undefined);
  seen.push({ call, own: message.signal });
  return gate.promise;
}

@Listener({ purpose: 'payments' })
class PaymentListener {
  @OnEvent(TOPIC)
  @RawInput()
  @Output('undefined')
  paid(_data: unknown, ctx: HandlerContext): Promise<void> {
    assert.equal(callSignal.signal, ctx.signal);
    return pay(ctx.get(EVENT_MESSAGE));
  }
}

afterEach(async () => {
  gate.resolve(undefined);
  await listeners.stop();
  listeners.$testReset();
  brokers.$testReset();
  logger.$testReset();
  seen.length = 0;
});

/** A broker that hands the messages of `TOPIC` to `pay`: as a plain handler, or a listener. */
async function start(isListener: boolean, handlerTimeoutMs: number): Promise<RefusingBroker> {
  gate = Promise.withResolvers<undefined>();
  const broker = RefusingBroker.refusing()
    .configure({ retries: 0, retryDelayMs: 0, handlerTimeoutMs, handlerGraceMs: 0 })
    .attach();
  await broker.connect();
  onTestFinished(async () => {
    gate.resolve(undefined);
    await broker.close();
  });
  if (isListener) {
    const lifecycle = testTool.lifecycle([BrokerHost, PaymentListener]);
    onTestFinished(async () => {
      gate.resolve(undefined);
      await lifecycle.stop();
    });
    await lifecycle.start();
  } else {
    await broker.subscribe({ topics: TOPIC, purpose: 'payments', handler: pay });
  }
  return broker;
}

/** The first run of the handler, once it began. */
async function begun(count = 1): Promise<Seen> {
  await testTool.until(() => seen.length === count);
  const run = seen[count - 1];
  assert.ok(run !== undefined);
  return run;
}

describe.each([
  ['a plain handler', false],
  ['a listener', true],
] as const)('the signal of the calls of %s', (_name, isListener) => {
  test('[broker-t626] is aborted when the time of the message is up, with the reason of its own signal', async () => {
    const broker = await start(isListener, 30);
    await broker.publish(TOPIC, { data: 1 });
    const { call, own } = await begun();
    assert.equal(call.aborted, false);
    await testTool.until(() => own.aborted);
    assert.equal(call.aborted, true);
    assert.ok(call.reason instanceof HandlerTimeoutError);
    assert.equal(call.reason, own.reason);
  });

  test('[broker-t627] is aborted when the lease of the message is lost, with the reason of the lease', async () => {
    const broker = await start(isListener, 60_000);
    broker.lease = new AbortController();
    await broker.publish(TOPIC, { data: 1 });
    const { call, own } = await begun();
    assert.equal(call.aborted, false);
    const lost = new BrokerUnavailableError({ connection: 'main', driver: 'memory', op: 'lock' });
    broker.lease.abort(lost);
    await testTool.until(() => call.aborted);
    assert.equal(call.reason, lost);
    assert.equal(own.reason, lost);
  });

  test('[broker-t630] is aborted by a lease lost while its consumer stops and waits for it', async () => {
    const broker = await start(isListener, 60_000);
    broker.lease = new AbortController();
    await broker.publish(TOPIC, { data: 1 });
    const { call, own } = await begun();
    const closing = broker.close();
    await testTool.until(() => own.aborted);
    assert.equal(call.aborted, false);
    const lost = new BrokerUnavailableError({ connection: 'main', driver: 'memory', op: 'lock' });
    broker.lease.abort(lost);
    await testTool.until(() => call.aborted);
    assert.equal(call.reason, lost);
    await closing;
  });

  test('[broker-t628] is left alone by a stop and at the end of the drain time, also when the closing connection takes the lease', async () => {
    const broker = await start(isListener, 60_000);
    broker.lease = new AbortController();
    await broker.publish(TOPIC, { data: 1 });
    const { call, own } = await begun();
    // A drain of 20 ms for each phase; the handler outlasts it.
    await broker.close(60);
    assert.equal(own.aborted, true);
    assert.equal(call.aborted, false);
    broker.lease.abort(new BrokerUnavailableError({ connection: 'main', op: 'channel' }));
    await testTool.settle(20);
    assert.equal(call.aborted, false);
  });

  test('[broker-t629] is let go when the handler ends: nothing later aborts it, and the next message has its own', async () => {
    const broker = await start(isListener, 100);
    broker.lease = new AbortController();
    await broker.publish(TOPIC, { data: 1 });
    const first = await begun();
    gate.resolve(undefined);
    await broker.drain();
    broker.lease.abort(new BrokerUnavailableError({ connection: 'main', op: 'lock' }));
    broker.lease = undefined;
    gate = Promise.withResolvers<undefined>();
    await broker.publish(TOPIC, { data: 2 });
    const second = await begun(2);
    assert.notEqual(second.call, first.call);
    await testTool.until(() => second.call.aborted);
    assert.equal(first.call.aborted, false);
  });
});
