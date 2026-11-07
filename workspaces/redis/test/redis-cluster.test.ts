import { afterEach, describe, expect, it } from 'vitest';
import { config, DeveloperError, stereotypes } from '@leyyo/core';
import { pubSubs } from '@leyyo/pubsub';
import { pubSubSuite } from '@leyyo/pubsub/testing';
import { RedisClusterPubSub } from '@leyyo/pubsub-redis';

// Runs against a real cluster when REDIS_CLUSTER_URL is set (a node of it, e.g.
// `redis://localhost:7000`); skipped otherwise. Nodes are reached on 127.0.0.1 at the port they
// announce, as a cluster in Docker on a developer machine needs.
const url = process.env['REDIS_CLUSTER_URL'];

describe.skipIf(url === undefined)('[5] redis cluster', () => {
  pubSubSuite(5, async (prefix) => {
    const pubsub = RedisClusterPubSub.create(prefix)
      .cluster({
        rootNodes: [{ url: url ?? '' }],
        nodeAddressMap: (address: string) => ({
          host: '127.0.0.1',
          port: Number(address.split(':').at(-1)),
        }),
      })
      .attach();
    await pubsub.connect();
    return { pubsub };
  });
});

describe('[6.1] cluster setup without a server', () => {
  afterEach(() => {
    pubSubs.$testReset();
    config.$testReset();
  });

  it('[6.1.1] sharded channels have no patterns; nothing exists before connecting', () => {
    const cluster = RedisClusterPubSub.create('early').attach();
    expect(cluster.hasPatterns).toBe(false);
    expect(cluster.isConnected).toBe(false);
    expect(() => cluster.native).toThrow(DeveloperError);
    expect(stereotypes.of(cluster)?.sub).toBe('redis');
  });

  it('[6.1.2] connecting without nodes in code or REDIS_URL is a developer error', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const error = await RedisClusterPubSub.create('no-nodes')
      .attach()
      .connect()
      .then(
        () => undefined,
        (e: unknown) => e,
      );
    expect((error as DeveloperError).code).toBe('leyyo.pubsub.redis.missing-nodes');
  });
});
