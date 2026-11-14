import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/broker-kafka', () => import('@leyyo/broker-kafka'));
