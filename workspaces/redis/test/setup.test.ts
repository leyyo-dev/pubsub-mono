import { afterEach, describe, expect, it, vi } from 'vitest';
import type { DeveloperError } from '@leyyo/core';
import { config, ConfigLoadError, envSource, registry, Sealed, stereotypes } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { cache } from '@leyyo/cache';
import { CacheRedis } from '@leyyo/cache-redis';
import { pubsubs } from '@leyyo/pubsub';
import { PUBSUB_REDIS_CONFIG, PubsubRedis, PubsubRedisConfig } from '@leyyo/pubsub-redis';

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
    config.load({ sources: [testTool.source()] });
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
    const redis = PubsubRedis.create().configure(PUBSUB_REDIS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    expect(redis.$leyyo.options()).toMatchObject({
      url: 'redis://events:6379/0',
      prefix: 'svc',
      channelPrefix: 'dev',
    });
    expect(redis.hasPatterns).toBe(true);
  });

  it('[3.4.2] several matching cache connections stop the start', async () => {
    CacheRedis.create('one').configure({ url: NOWHERE }).attach();
    CacheRedis.create('two').configure({ url: NOWHERE }).attach();
    const redis = PubsubRedis.create().configure({ url: NOWHERE }).attach();
    await expect(redis.connect()).rejects.toMatchObject({ code: 'leyyo.pubsub.ambiguous-share' });
  });

  it('[3.4.3] a shared cache connection set up as a cluster stops the start', async () => {
    CacheRedis.create('cluster').configure({ url: NOWHERE }).cluster().attach();
    const redis = PubsubRedis.create().configure({ url: NOWHERE }).attach();
    await expect(redis.connect()).rejects.toMatchObject({
      code: 'leyyo.cache.redis.not-single-server',
      params: { area: 'pubsub', topology: 'cluster', cache: 'cluster' },
    });
  });

  it('[3.4.4] a shared cache connection set up behind a proxy stops the start', async () => {
    CacheRedis.create('proxy').configure({ url: NOWHERE }).proxy().attach();
    const redis = PubsubRedis.create().configure({ url: NOWHERE }).attach();
    await expect(redis.connect()).rejects.toMatchObject({
      code: 'leyyo.cache.redis.not-single-server',
      params: { area: 'pubsub', topology: 'proxy', cache: 'proxy' },
    });
  });
});

// Against the local my-redis-cluster and my-twemproxy when their URLs are set
// (CACHE_REDIS_CLUSTER_URL, CACHE_REDIS_PROXY_URL); skipped otherwise.
const env = testTool.envOf('CACHE_REDIS');
const clusterUrl = env['clusterUrl'];
const proxyUrl = env['proxyUrl'];

describe('[3.5] servers that are not a single one', () => {
  it.skipIf(clusterUrl === undefined)('[3.5.1] a Redis Cluster stops the start', async () => {
    const redis = PubsubRedis.create()
      .configure({ url: clusterUrl ?? '' })
      .attach();
    await expect(redis.connect()).rejects.toMatchObject({
      code: 'leyyo.cache.redis.not-single-server',
      params: { area: 'pubsub', topology: 'cluster' },
    });
    expect(redis.isConnected).toBe(false);
  });

  it.skipIf(proxyUrl === undefined)('[3.5.2] a proxy stops the start', async () => {
    const redis = PubsubRedis.create()
      .configure({ url: proxyUrl ?? '' })
      .attach();
    await expect(redis.connect()).rejects.toMatchObject({
      code: 'leyyo.cache.redis.not-single-server',
      params: { area: 'pubsub', topology: 'proxy' },
    });
    expect(redis.isConnected).toBe(false);
  });

  it.skipIf(clusterUrl === undefined)(
    '[3.5.3] a shared cache connection on a cluster node, set up without .cluster(), fails its own open and stops the start',
    async () => {
      const root = CacheRedis.create('plain')
        .configure({ url: clusterUrl ?? '' })
        .attach();
      const redis = PubsubRedis.create()
        .configure({ url: clusterUrl ?? '' })
        .attach();
      try {
        await expect(redis.connect()).rejects.toMatchObject({
          code: 'leyyo.cache.redis.wrong-topology',
          params: { cache: 'plain', server: 'cluster' },
        });
        // The shared connection found out itself, before it opened.
        expect(root.isConnected).toBe(false);
      } finally {
        await root.close();
      }
    },
  );
});

describe('[3.6] sealed fields', () => {
  it('[3.6.1] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
    const sealed = registry
      .decoratorsOf(PubsubRedisConfig, { def: registry.get(Sealed) })
      .map((e) => e.member)
      .sort();
    expect(sealed).toEqual(expect.arrayContaining(['channelPrefix', 'url']));
    expect(
      sealed.filter((f) => ['isBaggageTrusted', 'maxPending', 'stopTimeoutMs'].includes(f ?? '')),
    ).toEqual([]);
  });
});
