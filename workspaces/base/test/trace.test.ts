import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { AsyncLocalStorage } from 'node:async_hooks';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { tracing, type CallTracer, type HeaderBag } from '@leyyo/core';
import { brokers, Listener, listeners, OnEvent } from '@leyyo/broker';
import { openMemory } from './fixtures/support.ts';

/** A span of the fake tracer. */
interface FakeSpan {
  readonly name: string;
  readonly kind: string;
  readonly traceId: string;
  readonly spanId: string;
  readonly parentId: string | undefined;
}

/**
 * A tracer like `@leyyo/app-otel`'s: the active span is the parent, else the trace read from the
 * headers; `traceparent` written and read as W3C Trace Context.
 */
class FakeTracer implements CallTracer {
  readonly spans: FakeSpan[] = [];
  private readonly _active = new AsyncLocalStorage<FakeSpan>();
  private _next = 0;

  start(name: string, kind: string, parent: unknown): ReturnType<CallTracer['start']> {
    const base = this._active.getStore() ?? (parent as FakeSpan | undefined);
    const span: FakeSpan = {
      name,
      kind,
      traceId: base?.traceId ?? this._id(32),
      spanId: this._id(16),
      parentId: base?.spanId,
    };
    this.spans.push(span);
    return {
      within: (fn) => this._active.run(span, fn),
      end: () => undefined,
    };
  }

  inject(headers: Record<string, string>): void {
    const span = this._active.getStore();
    if (span !== undefined) {
      headers['traceparent'] = `00-${span.traceId}-${span.spanId}-01`;
    }
  }

  extract(headers: HeaderBag): unknown {
    const value = headers['traceparent'];
    const [, traceId, spanId] = (typeof value === 'string' ? value : '').split('-');
    return traceId === undefined || spanId === undefined
      ? undefined
      : { name: 'remote', kind: 'remote', traceId, spanId, parentId: undefined };
  }

  activeIds(): { traceId: string; spanId: string } | undefined {
    const span = this._active.getStore();
    return span === undefined ? undefined : { traceId: span.traceId, spanId: span.spanId };
  }

  private _id(length: number): string {
    this._next++;
    return this._next.toString(16).padStart(length, '0');
  }
}

const TRACE_ID = '4bf92f3577b34da6a3ce929d0e0e4736';
const PARENT_ID = '00f067aa0ba902b7';

@Listener({ purpose: 'receipts', retries: 0 })
class ReceiptListener {
  @OnEvent('rentals.bike-rented')
  rented(): Promise<void> {
    return Promise.reject(new Error('mail server down'));
  }
}

let tries = 0;

@Listener({ purpose: 'invoices', retries: 1, retryDelayMs: 60_000 })
class InvoiceListener {
  @OnEvent('rentals.bike-returned')
  returned(): Promise<void> {
    tries++;
    return Promise.reject(new Error('ledger down'));
  }
}

afterEach(async () => {
  await listeners.stop();
  listeners.$testReset();
  brokers.$testReset();
  tracing.$testReset();
});

describe('trace of a message', () => {
  test('[broker-t342] the consumer continues the trace of the message; the lines after the handler carry it', async () => {
    const tracer = new FakeTracer();
    tracing.use(tracer);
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
    const broker = await openMemory();
    await listeners.mount({ listeners: [ReceiptListener] });
    await broker.publish('rentals.bike-rented', {
      data: {},
      headers: { traceparent: `00-${TRACE_ID}-${PARENT_ID}-01` },
    });
    await broker.drain();
    await testTool.flush();
    const process = tracer.spans.find((s) => s.name === 'process rentals.bike-rented');
    testMatch.like(process, { kind: 'event', traceId: TRACE_ID, parentId: PARENT_ID });
    const handler = tracer.spans.find((s) => s.name.includes('ReceiptListener'));
    testMatch.like(handler, { traceId: TRACE_ID, parentId: process?.spanId });
    testMatch.like(
      tracer.spans.find((s) => s.name === 'settle rentals.bike-rented'),
      { traceId: TRACE_ID, parentId: PARENT_ID },
    );
    // The handler's failure is written after its span ended, the dead letter in a step of its own.
    for (const message of ['handler failed', 'a message goes to the dead letters']) {
      const line = printed.find((p) => p.includes(message));
      assert.ok(line !== undefined, message);
      testMatch.like(JSON.parse(line), { context: { kind: 'event', traceId: TRACE_ID } });
    }
  });

  test('[broker-t464] a warning of a try written after its span (a stop) carries the trace of the message too', async () => {
    const tracer = new FakeTracer();
    tracing.use(tracer);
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
    tries = 0;
    const broker = await openMemory();
    await listeners.mount({ listeners: [InvoiceListener] });
    await broker.publish('rentals.bike-returned', {
      data: {},
      headers: { traceparent: `00-${TRACE_ID}-${PARENT_ID}-01` },
    });
    await testTool.until(() => tries === 1);
    // The consumer stops after the first try failed.
    await listeners.stop();
    const line = await testTool.until(() =>
      printed.find((p) => p.includes('"message":"a consumer stop')),
    );
    testMatch.like(JSON.parse(line), { context: { kind: 'event', traceId: TRACE_ID } });
  });
});
