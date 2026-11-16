import { metricFactory, testResets, type MetricCounter, type MetricHistogram } from '@leyyo/core';
import type { ConsumeResult } from './consume-result.ts';

/**
 * The Prometheus metrics of the brokers, created through `metricFactory` of `@leyyo/core` at their
 * first use. Nothing is measured until the application plugs a metrics package into the core.
 */
export interface BrokerMetrics {
  /** Counts messages published to a topic. */
  published(connection: string, topic: string, count: number): void;
  /** Counts a consumed message and how long its handling took, retries included. */
  consumed(connection: string, topic: string, result: ConsumeResult, seconds: number): void;
  /** Only for tests: forgets the metrics, so they are created again at their next use. */
  $testReset(): void;
}

class BrokerMetricsImpl implements BrokerMetrics {
  private _published: MetricCounter | undefined;
  private _consumed: MetricCounter | undefined;
  private _duration: MetricHistogram | undefined;

  published(connection: string, topic: string, count: number): void {
    this._published ??= metricFactory.createCounter({
      name: 'broker_messages_published_total',
      help: 'Messages published to a topic',
      labelNames: ['connection', 'topic'],
    });
    this._published.inc({ connection, topic }, count);
  }

  consumed(connection: string, topic: string, result: ConsumeResult, seconds: number): void {
    this._consumed ??= metricFactory.createCounter({
      name: 'broker_messages_consumed_total',
      help: 'Messages consumed from a topic, by how their handling ended',
      labelNames: ['connection', 'topic', 'result'],
    });
    this._duration ??= metricFactory.createHistogram({
      name: 'broker_message_duration_seconds',
      help: 'How long handling a consumed message took, retries included',
      labelNames: ['connection', 'topic'],
    });
    this._consumed.inc({ connection, topic, result });
    this._duration.observe({ connection, topic }, seconds);
  }

  $testReset(): void {
    this._published = undefined;
    this._consumed = undefined;
    this._duration = undefined;
  }
}

/** The metrics of the brokers of the process. */
export const brokerMetrics: BrokerMetrics = new BrokerMetricsImpl();

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.broker.metrics', () => {
  brokerMetrics.$testReset();
});
