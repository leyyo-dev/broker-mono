import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/broker-azure', () => import('@leyyo/broker-azure'));
