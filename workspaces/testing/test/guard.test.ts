import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/broker-testing', () => import('@leyyo/broker-testing'));
