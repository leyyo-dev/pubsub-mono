import { describe } from 'vitest';
import { RedisCache } from '@leyyo/cache-redis';
import { pubSubSuite } from '@leyyo/pubsub/testing';
import { RedisPubSub } from '@leyyo/pubsub-redis';

// Runs against a real server when REDIS_URL is set (e.g. `redis://:password@localhost:6379` of
// the local docker Redis); skipped otherwise. Channels of a run carry a prefix of their own.
const url = process.env['REDIS_URL'];

describe.skipIf(url === undefined)('[2] redis', () => {
  pubSubSuite(2, async (prefix) => {
    const pubsub = RedisPubSub.create(prefix)
      .redis({ url: url ?? '' })
      .attach();
    await pubsub.connect();
    return { pubsub };
  });
});

describe.skipIf(url === undefined)('[4] redis shared with a cache', () => {
  pubSubSuite(4, async (prefix) => {
    const redisCache = RedisCache.create(`${prefix}-cache`)
      .redis({ url: url ?? '' })
      .cache({ prefix })
      .attach();
    const pubsub = RedisPubSub.create(`${prefix}-shared`).share(`${prefix}-cache`).attach();
    await pubsub.connect();
    return {
      pubsub,
      dispose: async () => {
        await redisCache.close();
      },
    };
  });
});
