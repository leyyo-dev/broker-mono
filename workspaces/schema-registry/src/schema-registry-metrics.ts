import { metricFactory, testResets, type MetricCounter, type MetricHistogram } from '@leyyo/core';

/**
 * The Prometheus metrics of the schema registries, created through `metricFactory` of
 * `@leyyo/core` at their first use; nothing is measured until the application plugs a metrics
 * package into the core. The labels are bounded: the name of the broker (`connection`), the call
 * (`op`) and the kind of a failure; never a topic, a subject or an id.
 */
export interface SchemaRegistryMetrics {
  /**
   * Counts a question the registry answered: `lookup` (the id of a schema under its subject),
   * `read` (the schema of an id) or `subjects` (the subjects of an id).
   */
  lookup(connection: string, op: 'lookup' | 'read' | 'subjects'): void;
  /** Counts a schema the registry took (or knew) and answered the id of. */
  registered(connection: string): void;
  /**
   * Counts a message served without a call of the registry: by the kept id of its event (`id`,
   * a publish) or by the kept schema of its id (`schema`, a received message).
   */
  cacheHit(connection: string, cache: 'id' | 'schema'): void;
  /**
   * Counts a failure by its kind: `unavailable`, `authentication`, `incompatible`, `unknown`,
   * `foreign`, `invalid-id`, `unsupported-type`, `invalid-payload`.
   */
  failed(connection: string, kind: SchemaRegistryFailure): void;
  /** How long one call of the registry took, whatever its answer. */
  requested(connection: string, op: string, seconds: number): void;
  /** Only for tests: forgets the metrics, so they are created again at their next use. */
  $testReset(): void;
}

/** The kinds of failure the metrics tell apart. */
export type SchemaRegistryFailure =
  | 'unavailable'
  | 'authentication'
  | 'incompatible'
  | 'unknown'
  | 'foreign'
  | 'invalid-id'
  | 'unsupported-type'
  | 'invalid-payload';

class SchemaRegistryMetricsImpl implements SchemaRegistryMetrics {
  private _lookups: MetricCounter | undefined;
  private _registrations: MetricCounter | undefined;
  private _cacheHits: MetricCounter | undefined;
  private _failures: MetricCounter | undefined;
  private _duration: MetricHistogram | undefined;

  lookup(connection: string, op: 'lookup' | 'read' | 'subjects'): void {
    this._lookups ??= metricFactory.createCounter({
      name: 'broker_schema_registry_lookups_total',
      help: 'Questions a schema registry answered: the id of a schema, the schema or the subjects of an id',
      labelNames: ['connection', 'op'],
    });
    this._lookups.inc({ connection, op });
  }

  registered(connection: string): void {
    this._registrations ??= metricFactory.createCounter({
      name: 'broker_schema_registry_registrations_total',
      help: 'Schemas a schema registry took and answered the id of',
      labelNames: ['connection'],
    });
    this._registrations.inc({ connection });
  }

  cacheHit(connection: string, cache: 'id' | 'schema'): void {
    this._cacheHits ??= metricFactory.createCounter({
      name: 'broker_schema_registry_cache_hits_total',
      help: 'Messages served by a kept id or a kept schema, without a call of the schema registry',
      labelNames: ['connection', 'cache'],
    });
    this._cacheHits.inc({ connection, cache });
  }

  failed(connection: string, kind: SchemaRegistryFailure): void {
    this._failures ??= metricFactory.createCounter({
      name: 'broker_schema_registry_failures_total',
      help: 'Failures of a schema registry or of a message against it, by kind',
      labelNames: ['connection', 'kind'],
    });
    this._failures.inc({ connection, kind });
  }

  requested(connection: string, op: string, seconds: number): void {
    this._duration ??= metricFactory.createHistogram({
      name: 'broker_schema_registry_request_duration_seconds',
      help: 'How long one call of a schema registry took',
      labelNames: ['connection', 'op'],
    });
    this._duration.observe({ connection, op }, seconds);
  }

  $testReset(): void {
    this._lookups = undefined;
    this._registrations = undefined;
    this._cacheHits = undefined;
    this._failures = undefined;
    this._duration = undefined;
  }
}

/** The metrics of the schema registries of the process. */
export const schemaRegistryMetrics: SchemaRegistryMetrics = new SchemaRegistryMetricsImpl();

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.broker.schema.metrics', () => {
  schemaRegistryMetrics.$testReset();
});
