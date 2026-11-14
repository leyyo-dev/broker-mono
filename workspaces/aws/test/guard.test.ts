import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/broker-aws', () => import('@leyyo/broker-aws'));
