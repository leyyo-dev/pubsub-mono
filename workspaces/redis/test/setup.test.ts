import { afterEach, describe, expect, it } from 'vitest';
import { config, container, DeveloperError, stereotypes, token } from '@leyyo/core';
import { cache } from '@leyyo/cache';
import { MemoryCache } from '@leyyo/cache/testing';
import { RedisCache } from '@leyyo/cache-redis';
import { pubSubs } from '@leyyo/pubsub';
import { RedisPubSub } from '@leyyo/pubsub-redis';

afterEach(() => {
  pubSubs.$testReset();
  cache.$testReset();
  config.$testReset();
});

/** The key of the developer error a promise rejects with. */
async function codeOf(call: Promise<unknown>): Promise<string | undefined> {
  const error = await call.then(
    () => undefined,
    (e: unknown) => e,
  );
  return error instanceof DeveloperError ? error.code : undefined;
}

describe('[3.1] setup without a server', () => {
  it('[3.1.1] the client does not exist before connecting', () => {
    const redis = RedisPubSub.create('early').attach();
    expect(redis.isConnected).toBe(false);
    expect(() => redis.native).toThrow(DeveloperError);
  });

  it('[3.1.2] connecting without a URL in code, REDIS_URL or a shared cache is a developer error', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    expect(await codeOf(RedisPubSub.create('no-url').attach().connect())).toBe(
      'leyyo.pubsub.redis.missing-url',
    );
  });

  it('[3.1.3] closing a connection that never opened does nothing', async () => {
    await expect(RedisPubSub.create('idle').attach().close()).resolves.toBeUndefined();
  });

  it('[3.1.4] .redis(...) and .share(...) together are refused', () => {
    const redisCache = RedisCache.create('main').cache({ prefix: 't' }).attach();
    expect(() =>
      RedisPubSub.create('both').redis({ url: 'redis://localhost' }).share(redisCache).attach(),
    ).toThrow(expect.objectContaining({ code: 'leyyo.pubsub.redis.share-and-options' }));
  });

  it('[3.1.5] only a Redis cache can be shared, and only one that exists', async () => {
    MemoryCache.create('memory').cache({ prefix: 't' }).attach();
    expect(await codeOf(RedisPubSub.create('memory').share('memory').attach().connect())).toBe(
      'leyyo.pubsub.redis.not-a-redis-cache',
    );
    expect(await codeOf(RedisPubSub.create('missing').share('missing').attach().connect())).toBe(
      'leyyo.cache.not-found',
    );
  });
});

describe('[3.3] token', () => {
  it('[3.3.1] a DI token of something else than a Redis cache is refused at connect', async () => {
    const key = token<RedisCache>('test.pubsub.redis.NotACache');
    container.provide(key, { useValue: {} as RedisCache });
    expect(await codeOf(RedisPubSub.create('by-token').share(key).attach().connect())).toBe(
      'leyyo.pubsub.redis.not-a-redis-cache',
    );
  });
});

describe('[3.2] stereotype', () => {
  it('[3.2.1] an attached Redis connection is a `pubsub:redis`', () => {
    const redis = RedisPubSub.create('typed').attach();
    expect(stereotypes.of(redis)?.kind).toBe('pubsub');
    expect(stereotypes.of(redis)?.sub).toBe('redis');
  });
});
