import { afterAll, beforeAll, describe } from 'vitest';
import { config } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { recordStores, type RecordStore } from '@leyyo/record';
import { MysqlRecordStore } from '@leyyo/record-mysql';
import { PostgresRecordStore } from '@leyyo/record-postgres';
import type { SqlServerOptions } from '@leyyo/sql';
import { SqlMysql } from '@leyyo/sql-mysql';
import { SqlPostgres } from '@leyyo/sql-postgres';
import { ledgerSuite } from '@leyyo/broker-testing';
import { recordsEventLedger } from '../src/records-event-ledger.ts';
import { vitestKit } from '@leyyo/test/vitest';

// The records ledger on real servers, each when its keys are set (the keys of the drivers'
// configs); skipped otherwise. Each run makes a place of its own (a schema, a database) and
// removes it at the end; the suite takes event ids of its own, so nothing is emptied in between.
const SERVER_MS = 240_000;

/** The record store of a run and how to remove its place. */
interface ServerTarget {
  readonly store: RecordStore;
  readonly dispose: () => Promise<void>;
}

const sql = (prefix: string): SqlServerOptions => {
  const env = testTool.envOf(prefix);
  return {
    host: env['host'] ?? '',
    port: env['port'] === undefined ? undefined : Number(env['port']),
    database: env['database'] ?? '',
    user: env['user'] ?? '',
    password: env['password'],
  };
};

/** The shared suite on the record store `create` makes, under `name`. */
function serverSuite(name: string, create: (place: string) => Promise<ServerTarget>): void {
  let target: ServerTarget | undefined;

  beforeAll(async () => {
    if (!config.isLoaded) {
      config.load({ sources: [testTool.source({})] });
    }
    target = await create(`inbox_${String(process.pid)}_${String(Date.now() % 1_000_000)}`);
    await recordsEventLedger({ store: target.store.name }).ensure();
  }, SERVER_MS);

  afterAll(async () => {
    try {
      await target?.dispose();
    } finally {
      await target?.store.close();
      recordStores.$testReset();
    }
  }, SERVER_MS);

  // The servers' clocks are real: the suite waits, a second so a slow round trip never ends a hold.
  ledgerSuite(
    `records on ${name}`,
    async () => {
      const ledger = recordsEventLedger({ store: target?.store.name ?? '' });
      await ledger.open();
      return { ledger };
    },
    { passMs: 1000, marginMs: 300 },
  );
}

describe.skipIf(testTool.envOf('SQL_POSTGRES')['host'] === undefined)(
  'postgres',
  () => {
    vitestKit.useRealRun({
      package: '@leyyo/broker-records',
      target: 'PostgreSQL 16 (postgres:16-alpine)',
      kind: 'container',
    });
    serverSuite('postgres', async (place) => {
      const prefix = place.replaceAll('_', '-');
      const database = SqlPostgres.create(`${prefix}-db`).configure(sql('SQL_POSTGRES')).attach();
      await database.connect();
      await database.execute(`CREATE SCHEMA ${place}`);
      const store = PostgresRecordStore.create(prefix).database(database).schema(place).attach();
      await store.connect();
      return {
        store,
        dispose: async () => {
          await database.execute(`DROP SCHEMA IF EXISTS ${place} CASCADE`);
          await database.close();
        },
      };
    });
  },
  SERVER_MS,
);

describe.skipIf(testTool.envOf('SQL_MYSQL')['host'] === undefined)(
  'mysql',
  () => {
    vitestKit.useRealRun({
      package: '@leyyo/broker-records',
      target: 'MySQL 8.4 (mysql:8.4)',
      kind: 'container',
    });
    serverSuite('mysql', async (place) => {
      const prefix = place.replaceAll('_', '-');
      const database = SqlMysql.create(`${prefix}-db`).configure(sql('SQL_MYSQL')).attach();
      await database.connect();
      await database.execute(`CREATE SCHEMA ${place}`);
      const store = MysqlRecordStore.create(prefix).database(database).schema(place).attach();
      await store.connect();
      return {
        store,
        dispose: async () => {
          await database.execute(`DROP DATABASE IF EXISTS ${place}`);
          await database.close();
        },
      };
    });
  },
  SERVER_MS,
);
