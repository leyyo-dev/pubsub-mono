import { afterEach, describe, expect, it } from 'vitest';
import { DeveloperError, stereotypes } from '@leyyo/core';
import { pubsubs } from '@leyyo/pubsub';
import { pubsubSuite } from '@leyyo/pubsub/testing';
import { PubsubRedis } from '@leyyo/pubsub-redis';

// Runs against a real cluster when PUBSUB_REDIS_CLUSTER_URL is set (a node of it, e.g.
// `redis://localhost:17000`, the local my-redis-cluster); skipped otherwise. Nodes are reached on 127.0.0.1 at the port they
// announce, as a cluster in Docker on a developer machine needs.
const url = process.env['PUBSUB_REDIS_CLUSTER_URL'];

describe.skipIf(url === undefined)('[5] redis cluster', () => {
  pubsubSuite(5, async (prefix) => {
    const pubsub = PubsubRedis.create(prefix)
      .configure({ url: url ?? '', isCluster: true })
      .native({
        cluster: {
          nodeAddressMap: (address: string) => ({
            host: '127.0.0.1',
            port: Number(address.split(':').at(-1)),
          }),
        },
      })
      .attach();
    await pubsub.connect();
    return { pubsub };
  });
});

describe('[6.1] cluster setup without a server', () => {
  afterEach(() => {
    pubsubs.$testReset();
  });

  it('[6.1.1] sharded channels have no patterns; nothing exists before connecting', () => {
    const cluster = PubsubRedis.create('early')
      .configure({ url: 'redis://127.0.0.1:1', isCluster: true })
      .attach();
    expect(cluster.hasPatterns).toBe(false);
    expect(cluster.isConnected).toBe(false);
    expect(() => cluster.native).toThrow(DeveloperError);
    expect(stereotypes.of(cluster)?.sub).toBe('redis');
  });
});
