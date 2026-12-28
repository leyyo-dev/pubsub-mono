import { Config, Field } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';

/** The FQN of `PubsubConfig`. */
export const PUBSUB_CONFIG = FQN.of('PubsubConfig');

/**
 * The settings of every pub/sub connection of the process, `PUBSUB_*`: operations force an open or
 * hold the subscribers back without code. Each wins over the same key of a connection's own config
 * (`PUBSUB_REDIS_EAGER`, `PUBSUB_REDIS_LISTENERS`) and over its `.configure(...)`.
 */
@Config(PUBSUB_CONFIG, { prefix: 'PUBSUB' })
export class PubsubConfig {
  /**
   * `PUBSUB_EAGER`: every connection opens at start, also one without subscribers; when unset each
   * connection's own `eager` decides (off by default: a connection without subscribers opens on its
   * first publish).
   */
  @Field('boolean | undefined')
  eager: boolean | undefined;
  /**
   * `PUBSUB_LISTENERS`: `off` holds the subscribers of every connection back at start (web pods of
   * an image whose worker pods subscribe); `subscribers.start(...)` starts them. When unset each
   * connection's own `listeners` decides (on by default).
   */
  @Field('boolean | undefined')
  listeners: boolean | undefined;
}
