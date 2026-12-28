import { Config, Field, Sealed } from '@leyyo/core';
import type { PubsubOptions } from '@leyyo/pubsub';
import { SqlPostgresConfig, type SqlPostgresOptions } from '@leyyo/sql-postgres';
import { FQN } from '../leyyo/namespace.ts';

/** The FQN of `PubsubPostgresConfig`, its token in `.configure(...)`. */
export const PUBSUB_POSTGRES_CONFIG = FQN.of('PubsubPostgresConfig');

/**
 * The options of a PostgreSQL pub/sub connection: those of the connection of `@leyyo/sql-postgres`
 * it runs on, and the channel prefix.
 */
export interface PubsubPostgresOptions extends SqlPostgresOptions, PubsubOptions {}

/**
 * The config of a PostgreSQL pub/sub connection, `PUBSUB_POSTGRES_*`, read only when a connection
 * uses it (`.configure(PUBSUB_POSTGRES_CONFIG)`). It is `SqlPostgresConfig` under its own prefix: a
 * key that is not set falls back to `SQL_POSTGRES_*` (after pg's own aliases), except the password,
 * which is a secret (`PUBSUB_POSTGRES_PASSWORD` is set on its own).
 */
@Config(PUBSUB_POSTGRES_CONFIG, {
  prefix: 'PUBSUB_POSTGRES',
  onDemand: true,
  fallback: 'SQL_POSTGRES',
})
export class PubsubPostgresConfig extends SqlPostgresConfig implements PubsubPostgresOptions {
  /** `PUBSUB_POSTGRES_CHANNEL_PREFIX`: a first segment before every channel on the wire. */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  channelPrefix: string | undefined;
  /**
   * `PUBSUB_POSTGRES_IS_BAGGAGE_TRUSTED`: subscribers read the `baggage` header. The connection's own
   * setting wins; without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by
   * default).
   */
  @Field('boolean | undefined')
  isBaggageTrusted: boolean | undefined;
  /** `PUBSUB_POSTGRES_MAX_PENDING`: messages a subscriber holds before new ones are dropped; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  maxPending: number | undefined;
  /** `PUBSUB_POSTGRES_STOP_TIMEOUT_MS`: how long a stop waits for the messages held; 10000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  stopTimeoutMs: number | undefined;
  /** `PUBSUB_POSTGRES_HANDLER_TIMEOUT_MS`: how long a handler may take with one message; 60000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  handlerTimeoutMs: number | undefined;
  /** `PUBSUB_POSTGRES_HANDLER_GRACE_MS`: how long a timed-out handler may take to end; 5 % of the timeout (at least 1000) when missing. */
  @Field('leyyo.core.Integer | undefined')
  handlerGraceMs: number | undefined;
  /** `PUBSUB_POSTGRES_CALL_TIMEOUT_MS`: the longest one call of the connection may take; 120000 when missing, 0 turns it off. */
  @Field('leyyo.core.Integer | undefined')
  callTimeoutMs: number | undefined;
  /** `PUBSUB_POSTGRES_MAX_CHANNELS`: the most channels the connection keeps a marker for; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  maxChannels: number | undefined;
  /**
   * `PUBSUB_POSTGRES_EAGER`: the connection opens at start also without subscribers; off when missing
   * (it opens on its first publish). `PUBSUB_EAGER` wins over it.
   */
  @Field('boolean | undefined')
  override eager: boolean | undefined = undefined;
  /**
   * `PUBSUB_POSTGRES_LISTENERS`: `off` holds its subscribers back at start until
   * `subscribers.start(...)`; on when missing. `PUBSUB_LISTENERS` wins over it.
   */
  @Field('boolean | undefined')
  listeners: boolean | undefined;
}
