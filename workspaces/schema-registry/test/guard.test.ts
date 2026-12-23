import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/broker-schema-registry', () => import('@leyyo/broker-schema-registry'));
