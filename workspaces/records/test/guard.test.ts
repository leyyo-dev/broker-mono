import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/broker-records', () => import('@leyyo/broker-records'));
