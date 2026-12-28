import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, ConfigLoadError, envSource, registry, Sealed, stereotypes } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { cache } from '@leyyo/cache';
import { CacheRedis } from '@leyyo/cache-redis';
import {
  PubsubAuthenticationError,
  PubsubQuotaError,
  pubsubs,
  PubsubTimeoutError,
  PubsubUnavailableError,
} from '@leyyo/pubsub';
import { PUBSUB_REDIS_CONFIG, PubsubRedis, PubsubRedisConfig } from '@leyyo/pubsub-redis';

// Nothing listens here, so a connection the pub/sub opens itself fails.
const NOWHERE = 'redis://127.0.0.1:1/0';

afterEach(() => {
  pubsubs.$testReset();
  cache.$testReset();
  config.$testReset();
  vi.unstubAllEnvs();
});

describe('setup without a server', () => {
  test('[pubsub-t123] the client does not exist before connecting', () => {
    const redis = PubsubRedis.create('early').configure({ url: NOWHERE }).attach();
    assert.equal(redis.isConnected, false);
    assert.equal(redis.hasPatterns, true);
    assert.throws(() => redis.native, testMatch.error({ code: 'leyyo.pubsub.not-open' }));
  });

  test('[pubsub-t124] connecting without the URL of the config fails on the config', async () => {
    config.load({ sources: [testTool.source()] });
    const redis = PubsubRedis.create('no-url').configure(PUBSUB_REDIS_CONFIG).attach();
    await assert.rejects(redis.connect(), ConfigLoadError);
  });

  test('[pubsub-t300] a server that is away fails the connect with the error of the area', async () => {
    const redis = PubsubRedis.create('away')
      .configure({ url: NOWHERE })
      .native({ client: { socket: { reconnectStrategy: false } } })
      .attach();
    await assert.rejects(redis.connect(), PubsubUnavailableError);
    assert.equal(redis.isConnected, false);
  });

  test('[pubsub-t125] closing a connection that never opened does nothing', async () => {
    const redis = PubsubRedis.create('idle').configure({ url: NOWHERE }).attach();
    await assert.doesNotReject(redis.close());
  });
});

describe('stereotype', () => {
  test('[pubsub-t126] an attached Redis connection is a `pubsub:redis`', () => {
    const redis = PubsubRedis.create('typed').configure({ url: NOWHERE }).attach();
    assert.equal(stereotypes.of(redis)?.kind, 'pubsub');
    assert.equal(stereotypes.of(redis)?.sub, 'redis');
  });
});

describe('config and sharing (dsr.5)', () => {
  test('[pubsub-t127] the config falls back to CACHE_REDIS_*, except the secret URL', () => {
    vi.stubEnv('CACHE_REDIS_URL', 'redis://cache:6379/0');
    vi.stubEnv('CACHE_REDIS_PREFIX', 'svc');
    vi.stubEnv('PUBSUB_REDIS_URL', 'redis://events:6379/0');
    vi.stubEnv('PUBSUB_REDIS_CHANNEL_PREFIX', 'dev');
    const redis = PubsubRedis.create().configure(PUBSUB_REDIS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    testMatch.like(redis.$leyyo.options(), {
      url: 'redis://events:6379/0',
      prefix: 'svc',
      channelPrefix: 'dev',
    });
    assert.equal(redis.hasPatterns, true);
  });

  test('[pubsub-t128] several matching cache connections stop the start', async () => {
    CacheRedis.create('one').configure({ url: NOWHERE }).attach();
    CacheRedis.create('two').configure({ url: NOWHERE }).attach();
    const redis = PubsubRedis.create().configure({ url: NOWHERE }).attach();
    await assert.rejects(
      redis.connect(),
      testMatch.error({ code: 'leyyo.pubsub.ambiguous-share' }),
    );
  });

  test('[pubsub-t129] a shared cache connection set up as a cluster stops the start', async () => {
    CacheRedis.create('cluster').configure({ url: NOWHERE }).cluster().attach();
    const redis = PubsubRedis.create().configure({ url: NOWHERE }).attach();
    await assert.rejects(
      redis.connect(),
      testMatch.error({
        code: 'leyyo.cache.redis.not-single-server',
        params: { area: 'pubsub', topology: 'cluster', cache: 'cluster' },
      }),
    );
  });

  test('[pubsub-t130] a shared cache connection set up behind a proxy stops the start', async () => {
    CacheRedis.create('proxy').configure({ url: NOWHERE }).proxy().attach();
    const redis = PubsubRedis.create().configure({ url: NOWHERE }).attach();
    await assert.rejects(
      redis.connect(),
      testMatch.error({
        code: 'leyyo.cache.redis.not-single-server',
        params: { area: 'pubsub', topology: 'proxy', cache: 'proxy' },
      }),
    );
  });
});

// Against the local ly-redis-cluster and ly-twemproxy when their URLs are set
// (CACHE_REDIS_CLUSTER_URL, CACHE_REDIS_PROXY_URL); skipped otherwise.
const env = testTool.envOf('CACHE_REDIS');
const clusterUrl = env['clusterUrl'];
const proxyUrl = env['proxyUrl'];

describe('servers that are not a single one', () => {
  test.skipIf(clusterUrl === undefined)(
    '[pubsub-t131] a Redis Cluster stops the start',
    async () => {
      const redis = PubsubRedis.create()
        .configure({ url: clusterUrl ?? '' })
        .attach();
      await assert.rejects(
        redis.connect(),
        testMatch.error({
          code: 'leyyo.cache.redis.not-single-server',
          params: { area: 'pubsub', topology: 'cluster' },
        }),
      );
      assert.equal(redis.isConnected, false);
    },
  );

  test.skipIf(proxyUrl === undefined)('[pubsub-t132] a proxy stops the start', async () => {
    const redis = PubsubRedis.create()
      .configure({ url: proxyUrl ?? '' })
      .attach();
    await assert.rejects(
      redis.connect(),
      testMatch.error({
        code: 'leyyo.cache.redis.not-single-server',
        params: { area: 'pubsub', topology: 'proxy' },
      }),
    );
    assert.equal(redis.isConnected, false);
  });

  test.skipIf(clusterUrl === undefined)(
    '[pubsub-t133] a shared cache connection on a cluster node, set up without .cluster(), fails its own open and stops the start',
    async () => {
      const root = CacheRedis.create('plain')
        .configure({ url: clusterUrl ?? '' })
        .attach();
      const redis = PubsubRedis.create()
        .configure({ url: clusterUrl ?? '' })
        .attach();
      try {
        await assert.rejects(
          redis.connect(),
          testMatch.error({
            code: 'leyyo.cache.redis.wrong-topology',
            params: { cache: 'plain', server: 'cluster' },
          }),
        );
        // The shared connection found out itself, before it opened.
        assert.equal(root.isConnected, false);
      } finally {
        await root.close();
      }
    },
  );
});

describe('sealed fields', () => {
  test('[pubsub-t134] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
    const sealed = registry
      .decoratorsOf(PubsubRedisConfig, { def: registry.get(Sealed) })
      .map((e) => e.member)
      .sort();
    testMatch.same(sealed, testMatch.someOf(['channelPrefix', 'url']));
    testMatch.same(
      sealed.filter((f) => ['isBaggageTrusted', 'maxPending', 'stopTimeoutMs'].includes(f ?? '')),
      [],
    );
  });
});

describe('failures of the server', () => {
  test('[pubsub-t135] a Redis limit and a timed-out command fail the call only', () => {
    const pubsub = PubsubRedis.create('limits').configure({ url: NOWHERE }).attach();
    const map = (e: unknown, op = 'publish'): unknown =>
      (pubsub as unknown as { mapError(e: unknown, op: string): unknown }).mapError(e, op);
    const busy = map(new Error("OOM command not allowed when used memory > 'maxmemory'."));
    assert.ok(busy instanceof PubsubQuotaError);
    assert.equal(busy.params['$status'], 429);
    assert.ok(map(new Error('ERR max number of clients reached')) instanceof PubsubQuotaError);
    assert.ok(
      map(Object.assign(new Error(''), { name: 'TimeoutError' })) instanceof PubsubTimeoutError,
    );
    assert.ok(map(new Error('Socket closed unexpectedly')) instanceof PubsubUnavailableError);
  });
});

describe('refused credentials', () => {
  test('[pubsub-t136] a NOAUTH, WRONGPASS or NOPERM reply is PubsubAuthenticationError and fails the call only', () => {
    const pubsub = PubsubRedis.create('refused').configure({ url: NOWHERE }).attach();
    const map = (e: unknown, op = 'publish'): unknown =>
      (pubsub as unknown as { mapError(e: unknown, op: string): unknown }).mapError(e, op);
    for (const reply of [
      'NOAUTH Authentication required.',
      'WRONGPASS invalid username-password pair or user is disabled.',
      "NOPERM User leyyo has no permissions to access the 'orders' channel",
    ]) {
      assert.ok(map(new Error(reply)) instanceof PubsubAuthenticationError, reply);
    }
  });
});

describe('a subscription that fails half way', () => {
  test('[pubsub-t137] a failed pattern subscription leaves the channels it subscribed', async () => {
    const pubsub = PubsubRedis.create('half').configure({ url: NOWHERE }).attach();
    const calls: string[] = [];
    const inner = pubsub as unknown as {
      _connected: unknown;
      listen(options: object): Promise<unknown>;
    };
    inner._connected = {
      subscriber: {
        isOpen: true,
        subscribe: (channels: string[]) => {
          calls.push(`subscribe ${channels.join(',')}`);
          return Promise.resolve();
        },
        pSubscribe: () => Promise.reject(new Error('NOPERM no permissions')),
        unsubscribe: (channels: string[]) => {
          calls.push(`unsubscribe ${channels.join(',')}`);
          return Promise.resolve();
        },
      },
    };
    try {
      await assert.rejects(
        inner.listen({
          channels: ['orders.created'],
          patterns: ['orders.*'],
          onMessage: () => undefined,
        }),
      );
      testMatch.same(calls, ['subscribe orders.created', 'unsubscribe orders.created']);
    } finally {
      inner._connected = undefined;
    }
  });
});
