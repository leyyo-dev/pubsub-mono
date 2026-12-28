import { Config, Field, Sealed } from '@leyyo/core';
import { CacheRedisConfig, type CacheRedisOptions } from '@leyyo/cache-redis';
import type { PubsubOptions } from '@leyyo/pubsub';
import { FQN } from '../leyyo/namespace.ts';

/** The FQN of `PubsubRedisConfig`, its token in `.configure(...)`. */
export const PUBSUB_REDIS_CONFIG = FQN.of('PubsubRedisConfig');

/**
 * The options of a Redis pub/sub connection: those of the connection of `@leyyo/cache-redis` it
 * runs on (`url`, `prefix`) and the channel prefix.
 */
export interface PubsubRedisOptions extends CacheRedisOptions, PubsubOptions {}

/**
 * The config of a Redis pub/sub connection, `PUBSUB_REDIS_*`, read only when a connection uses it
 * (`.configure(PUBSUB_REDIS_CONFIG)`). It is `CacheRedisConfig` under its own prefix: a key that is
 * not set falls back to `CACHE_REDIS_*`, except the URL, which is a secret (`PUBSUB_REDIS_URL` is
 * set on its own).
 */
@Config(PUBSUB_REDIS_CONFIG, { prefix: 'PUBSUB_REDIS', onDemand: true, fallback: 'CACHE_REDIS' })
export class PubsubRedisConfig extends CacheRedisConfig implements PubsubRedisOptions {
  /** `PUBSUB_REDIS_CHANNEL_PREFIX`: a first segment before every channel on the wire. */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  channelPrefix: string | undefined;
  /**
   * `PUBSUB_REDIS_IS_BAGGAGE_TRUSTED`: subscribers read the `baggage` header. The connection's own
   * setting wins; without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by
   * default).
   */
  @Field('boolean | undefined')
  isBaggageTrusted: boolean | undefined;
  /** `PUBSUB_REDIS_MAX_PENDING`: messages a subscriber holds before new ones are dropped; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  maxPending: number | undefined;
  /** `PUBSUB_REDIS_STOP_TIMEOUT_MS`: how long a stop waits for the messages held; 10000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  stopTimeoutMs: number | undefined;
  /** `PUBSUB_REDIS_HANDLER_TIMEOUT_MS`: how long a handler may take with one message; 60000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  handlerTimeoutMs: number | undefined;
  /** `PUBSUB_REDIS_HANDLER_GRACE_MS`: how long a timed-out handler may take to end; 5 % of the timeout (at least 1000) when missing. */
  @Field('leyyo.core.Integer | undefined')
  handlerGraceMs: number | undefined;
  /** `PUBSUB_REDIS_CALL_TIMEOUT_MS`: the longest one call of the connection may take; 120000 when missing, 0 turns it off. */
  @Field('leyyo.core.Integer | undefined')
  callTimeoutMs: number | undefined;
  /** `PUBSUB_REDIS_MAX_CHANNELS`: the most channels the connection keeps a marker for; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  maxChannels: number | undefined;
  /**
   * `PUBSUB_REDIS_EAGER`: the connection opens at start also without subscribers; off when missing
   * (it opens on its first publish). `PUBSUB_EAGER` wins over it.
   */
  @Field('boolean | undefined')
  override eager: boolean | undefined = undefined;
  /**
   * `PUBSUB_REDIS_LISTENERS`: `off` holds its subscribers back at start until
   * `subscribers.start(...)`; on when missing. `PUBSUB_LISTENERS` wins over it.
   */
  @Field('boolean | undefined')
  listeners: boolean | undefined;
}
