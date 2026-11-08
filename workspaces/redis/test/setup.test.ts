import { afterEach, describe, expect, it, vi } from 'vitest';
import type { DeveloperError } from '@leyyo/core';
import { config, ConfigLoadError, envSource, stereotypes } from '@leyyo/core';
import { cache } from '@leyyo/cache';
import { CacheRedis } from '@leyyo/cache-redis';
import { pubsubs } from '@leyyo/pubsub';
import { PUBSUB_REDIS_CONFIG, PubsubRedis } from '@leyyo/pubsub-redis';

// Nothing listens here, so a connection the pub/sub opens itself fails.
const NOWHERE = 'redis://127.0.0.1:1/0';

afterEach(() => {
  pubsubs.$testReset();
  cache.$testReset();
  config.$testReset();
  vi.unstubAllEnvs();
});

describe('[3.1] setup without a server', () => {
  it('[3.1.1] the client does not exist before connecting', () => {
    const redis = PubsubRedis.create('early').configure({ url: NOWHERE }).attach();
    expect(redis.isConnected).toBe(false);
    expect(redis.hasPatterns).toBe(true);
    expect(() => redis.native).toThrow(
      expect.objectContaining({ code: 'leyyo.pubsub.not-open' }) as DeveloperError,
    );
  });

  it('[3.1.2] connecting without the URL of the config fails on the config', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const redis = PubsubRedis.create('no-url').configure(PUBSUB_REDIS_CONFIG).attach();
    await expect(redis.connect()).rejects.toBeInstanceOf(ConfigLoadError);
  });

  it('[3.1.3] closing a connection that never opened does nothing', async () => {
    const redis = PubsubRedis.create('idle').configure({ url: NOWHERE }).attach();
    await expect(redis.close()).resolves.toBeUndefined();
  });
});

describe('[3.2] stereotype', () => {
  it('[3.2.1] an attached Redis connection is a `pubsub:redis`', () => {
    const redis = PubsubRedis.create('typed').configure({ url: NOWHERE }).attach();
    expect(stereotypes.of(redis)?.kind).toBe('pubsub');
    expect(stereotypes.of(redis)?.sub).toBe('redis');
  });
});

describe('[3.4] config and sharing (dsr.5)', () => {
  it('[3.4.1] the config falls back to CACHE_REDIS_*, except the secret URL', () => {
    vi.stubEnv('CACHE_REDIS_URL', 'redis://cache:6379/0');
    vi.stubEnv('CACHE_REDIS_PREFIX', 'svc');
    vi.stubEnv('PUBSUB_REDIS_URL', 'redis://events:6379/0');
    vi.stubEnv('PUBSUB_REDIS_CHANNEL_PREFIX', 'dev');
    vi.stubEnv('PUBSUB_REDIS_IS_CLUSTER', 'true');
    const redis = PubsubRedis.create().configure(PUBSUB_REDIS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    expect(redis.$leyyo.options()).toMatchObject({
      url: 'redis://events:6379/0',
      prefix: 'svc',
      channelPrefix: 'dev',
      isCluster: true,
    });
    expect(redis.hasPatterns).toBe(false);
  });

  it('[3.4.2] several matching cache connections stop the start', async () => {
    CacheRedis.create('one').configure({ url: NOWHERE }).attach();
    CacheRedis.create('two').configure({ url: NOWHERE }).attach();
    const redis = PubsubRedis.create().configure({ url: NOWHERE }).attach();
    await expect(redis.connect()).rejects.toMatchObject({ code: 'leyyo.pubsub.ambiguous-share' });
  });
});
