import { Config, Field } from '@leyyo/core';
import { CacheRedisConfig, type CacheRedisOptions } from '@leyyo/cache-redis';
import type { PubsubOptions } from '@leyyo/pubsub';

/** The FQN of `PubsubRedisConfig`, its token in `.configure(...)`. */
export const PUBSUB_REDIS_CONFIG = 'leyyo.pubsub.redis.PubsubRedisConfig';

/**
 * The options of a Redis pub/sub connection: those of the connection of `@leyyo/cache-redis` it
 * runs on (`url`, `prefix`), the channel prefix and whether the server is a cluster.
 */
export interface PubsubRedisOptions extends CacheRedisOptions, PubsubOptions {
  /**
   * A Redis Cluster: `url` is one of its nodes (its user and password are every node's), and
   * channels are sharded (`SPUBLISH` / `SSUBSCRIBE`), without patterns; off when missing.
   */
  readonly isCluster?: boolean | undefined;
}

/**
 * The config of a Redis pub/sub connection, `PUBSUB_REDIS_*`, read only when a connection uses it
 * (`.configure(PUBSUB_REDIS_CONFIG)`). It is `CacheRedisConfig` under its own prefix: a key that is
 * not set falls back to `CACHE_REDIS_*`, except the URL, which is a secret (`PUBSUB_REDIS_URL` is
 * set on its own).
 */
@Config(PUBSUB_REDIS_CONFIG, { prefix: 'PUBSUB_REDIS', onDemand: true, fallback: 'CACHE_REDIS' })
export class PubsubRedisConfig extends CacheRedisConfig implements PubsubRedisOptions {
  /** `PUBSUB_REDIS_CHANNEL_PREFIX`: a first segment before every channel on the wire. */
  @Field('text | undefined') channelPrefix: string | undefined;
  /** `PUBSUB_REDIS_IS_CLUSTER`: the server is a Redis Cluster; off when missing. */
  @Field('boolean | undefined') isCluster: boolean | undefined;
}
