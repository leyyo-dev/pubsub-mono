import {
  Config,
  Field,
  Sealed,
  Secret,
  TransportInsecureConfig,
  type TransportInsecure,
} from '@leyyo/core';
import type { PubsubOptions } from '@leyyo/pubsub';
import { FQN } from '../leyyo/namespace.ts';

/** The FQN of `PubsubNatsConfig`, its token in `.configure(...)`. */
export const PUBSUB_NATS_CONFIG = FQN.of('PubsubNatsConfig');

/**
 * The options of a NATS pub/sub connection. TLS, credentials files and the timeouts of the
 * connection go to `.native(...)`.
 */
export interface PubsubNatsOptions extends PubsubOptions {
  /**
   * `host:port` of the servers; `tls://host:port` asks for TLS with the certificate verified (a
   * plain one on loopback only, or with `insecure`).
   */
  readonly servers: readonly string[];
  /** The user, with `password`. */
  readonly user?: string | undefined;
  /** The password of `user`. */
  readonly password?: string | undefined;
  /** A token, instead of a user and a password. */
  readonly token?: string | undefined;
  /**
   * The exception from the transport policy of `@leyyo/core` (common-1660): off loopback the
   * connection must use TLS with the certificate verified (a `tls://` server or the `tls` of
   * `.native(...)`) unless it has `insecure: { reason }`, which lets plain text or
   * `rejectUnauthorized: false` through. The reason is required in `staging` and `production`.
   */
  readonly insecure?: TransportInsecure | undefined;
}

/**
 * The config of a NATS pub/sub connection, `PUBSUB_NATS_*`, read only when a connection uses it
 * (`.configure(PUBSUB_NATS_CONFIG)`). nats.js reads no environment variable of its own, so there
 * are no aliases.
 */
@Config(PUBSUB_NATS_CONFIG, { prefix: 'PUBSUB_NATS', onDemand: true })
export class PubsubNatsConfig implements PubsubNatsOptions {
  /** `PUBSUB_NATS_SERVERS`: `host:port` (or `tls://host:port`) of the servers, separated by `;`. */
  @Field('List<leyyo.core.PlainText>')
  @Sealed()
  servers!: string[];
  /** `PUBSUB_NATS_USER`: the user, with `PUBSUB_NATS_PASSWORD`. */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  user: string | undefined;
  /** `PUBSUB_NATS_PASSWORD`: the password of the user. */
  @Field('leyyo.core.PlainText | undefined')
  @Secret()
  @Sealed()
  password: string | undefined;
  /** `PUBSUB_NATS_TOKEN`: a token, instead of a user and a password. */
  @Field('leyyo.core.PlainText | undefined')
  @Secret()
  @Sealed()
  token: string | undefined;
  /** `PUBSUB_NATS_CHANNEL_PREFIX`: a first segment before every channel on the wire. */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  channelPrefix: string | undefined;
  /**
   * `PUBSUB_NATS_IS_BAGGAGE_TRUSTED`: subscribers read the `baggage` header. The connection's own
   * setting wins; without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by
   * default).
   */
  @Field('boolean | undefined')
  isBaggageTrusted: boolean | undefined;
  /** `PUBSUB_NATS_MAX_PENDING`: messages a subscriber holds before new ones are dropped; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  maxPending: number | undefined;
  /** `PUBSUB_NATS_STOP_TIMEOUT_MS`: how long a stop waits for the messages held; 10000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  stopTimeoutMs: number | undefined;
  /** `PUBSUB_NATS_HANDLER_TIMEOUT_MS`: how long a handler may take with one message; 60000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  handlerTimeoutMs: number | undefined;
  /** `PUBSUB_NATS_HANDLER_GRACE_MS`: how long a timed-out handler may take to end; 5 % of the timeout (at least 1000) when missing. */
  @Field('leyyo.core.Integer | undefined')
  handlerGraceMs: number | undefined;
  /** `PUBSUB_NATS_CALL_TIMEOUT_MS`: the longest one call of the connection may take; 120000 when missing, 0 turns it off. */
  @Field('leyyo.core.Integer | undefined')
  callTimeoutMs: number | undefined;
  /** `PUBSUB_NATS_MAX_CHANNELS`: the most channels the connection keeps a marker for; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  maxChannels: number | undefined;
  /**
   * `PUBSUB_NATS_EAGER`: the connection opens at start also without subscribers; off when missing
   * (it opens on its first publish). `PUBSUB_EAGER` wins over it.
   */
  @Field('boolean | undefined')
  eager: boolean | undefined;
  /**
   * `PUBSUB_NATS_LISTENERS`: `off` holds its subscribers back at start until
   * `subscribers.start(...)`; on when missing. `PUBSUB_LISTENERS` wins over it.
   */
  @Field('boolean | undefined')
  listeners: boolean | undefined;
  /** `PUBSUB_NATS_INSECURE_REASON`: the exception from the transport policy, with its reason. */
  @Field(TransportInsecureConfig)
  @Sealed()
  insecure!: TransportInsecureConfig;
}
