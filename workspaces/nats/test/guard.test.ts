import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/broker-nats', () => import('@leyyo/broker-nats'));
