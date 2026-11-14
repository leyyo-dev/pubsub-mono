import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/pubsub-postgres', () => import('@leyyo/pubsub-postgres'));
