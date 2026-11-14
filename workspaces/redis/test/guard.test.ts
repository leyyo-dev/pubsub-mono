import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/pubsub-redis', () => import('@leyyo/pubsub-redis'));
