import { describe } from 'vitest';
import { testTool } from '@leyyo/core/testing';
import { cache } from '@leyyo/cache';
import { CacheRedis } from '@leyyo/cache-redis';
import { pubsubSuite } from '@leyyo/pubsub/testing/suite';
import { PubsubRedis } from '@leyyo/pubsub-redis';

// Runs against a real server when PUBSUB_REDIS_URL is set (e.g. `redis://:password@localhost:6379`
// of the local docker Redis); skipped otherwise. Channels of a run carry a prefix of their own.
const url = testTool.envOf('PUBSUB_REDIS')['url'];

describe.skipIf(url === undefined)('redis', () => {
  pubsubSuite(2, async (prefix) => {
    const pubsub = PubsubRedis.create(prefix)
      .configure({ url: url ?? '' })
      .attach();
    await pubsub.connect();
    return { pubsub };
  });
});

describe.skipIf(url === undefined)('redis shared with a cache (dsr.5.5)', () => {
  pubsubSuite(4, async (prefix) => {
    const redisCache = CacheRedis.create(`${prefix}-cache`)
      .configure({ url: url ?? '', prefix })
      .attach();
    const pubsub = PubsubRedis.create(`${prefix}-shared`)
      .configure({ url: url ?? '', prefix })
      .attach();
    await pubsub.connect();
    return {
      pubsub,
      dispose: async () => {
        await redisCache.close();
        cache.$testReset();
      },
    };
  });
});
