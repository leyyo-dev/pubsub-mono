import { config, container, DeveloperError, logger, Token } from '@leyyo/core';
import { cache } from '@leyyo/cache';
import {
  createClient,
  RedisCache,
  RedisConfig,
  type RedisClient,
  type RedisSetupOptions,
} from '@leyyo/cache-redis';
import {
  PubSub,
  PubSubSetup,
  type PubSubSetupOptions,
  type WireListener,
  type WireListenOptions,
  type WireMessage,
} from '@leyyo/pubsub';

/** The options of node-redis's `createClient`. */
export type RedisClientOptions = NonNullable<RedisSetupOptions['redis']>;

/** Options a Redis pub/sub setup collects, by setup method. */
export interface RedisPubSubSetupOptions extends PubSubSetupOptions {
  readonly redis?: RedisClientOptions;
  readonly share?: string | Token<RedisCache> | RedisCache;
}

/** The setup of `RedisPubSub`: `.redis(...)` or `.share(...)`, `.pubsub(...)`, `.attach()`. */
export class RedisPubSubSetup extends PubSubSetup<RedisPubSub, RedisPubSubSetupOptions> {
  /** The options of node-redis's `createClient`, passed through; Leyyo sets `disableOfflineQueue`. */
  redis(options: RedisClientOptions): this {
    return this.set('redis', options);
  }

  /**
   * Uses the server of a Redis cache of `@leyyo/cache-redis`, by its name, a DI token or itself
   * (`prv.6.3`): its client is duplicated with the same URL, credentials and TLS. The cache is
   * opened first when it is not.
   */
  share(redisCache: string | Token<RedisCache> | RedisCache): this {
    return this.set('share', redisCache);
  }
}

interface Connected {
  /** Publishes. */
  readonly client: RedisClient;
  /** Listens; a connection in subscriber mode takes no other commands. */
  readonly subscriber: RedisClient;
}

/** The envelope on the wire: Redis pub/sub has no headers. */
interface Envelope {
  readonly h: Record<string, string>;
  readonly v: string;
}

const log = logger.named('leyyo.pubsub.redis');

/** The envelope of a received message, or `undefined` when it is not one. */
function open(text: string): Envelope | undefined {
  try {
    const parsed = JSON.parse(text) as { h?: unknown; v?: unknown } | null;
    return typeof parsed?.v === 'string' && typeof parsed.h === 'object' && parsed.h !== null
      ? { h: parsed.h as Record<string, string>, v: parsed.v }
      : undefined;
  } catch {
    return undefined;
  }
}

/**
 * A pub/sub connection to Redis, on the node-redis of `@leyyo/cache-redis`:
 * `RedisPubSub.create().attach()` reads `REDIS_URL` (the `RedisConfig` of the cache) when it
 * connects; `.redis({ url })` gives another server, `.share('main')` the server of a Redis cache.
 * It keeps two connections, one to publish and one to listen. A message travels as a JSON envelope
 * with its headers. Redis Cluster's sharded channels are not supported yet.
 */
export class RedisPubSub extends PubSub<RedisClient> {
  private readonly _options: RedisClientOptions | undefined;
  private readonly _share: string | Token<RedisCache> | RedisCache | undefined;
  private _connected: Connected | undefined;

  /** The setup of a Redis pub/sub connection. */
  static create(name?: string): RedisPubSubSetup {
    return new RedisPubSubSetup(name, (o, n) => new RedisPubSub(n, o));
  }

  /** @throws {DeveloperError} `leyyo.pubsub.redis.share-and-options` when both are given. */
  protected constructor(name: string | undefined, options: Readonly<RedisPubSubSetupOptions>) {
    super('redis', name, options.pubsub);
    if (options.redis !== undefined && options.share !== undefined) {
      throw new DeveloperError(
        'leyyo.pubsub.redis.share-and-options',
        'Give either .redis(...) or .share(...); a shared cache brings its own options',
        { pubsub: this.name },
      );
    }
    this._options = options.redis;
    this._share = options.share;
  }

  /**
   * The client that publishes.
   * @throws {DeveloperError} `leyyo.pubsub.redis.not-connected` before `connect`.
   */
  get native(): RedisClient {
    return this._ready().client;
  }

  /** Whether both connections are ready. */
  get isConnected(): boolean {
    const connected = this._connected;
    return connected !== undefined && connected.client.isReady && connected.subscriber.isReady;
  }

  /**
   * Opens both connections.
   * @throws {DeveloperError} `leyyo.pubsub.redis.missing-url` when neither the code nor
   * `REDIS_URL` gives a URL, `leyyo.pubsub.redis.not-a-redis-cache` when the shared cache is of
   * another driver, `leyyo.cache.not-found` when there is no cache of the name.
   */
  async connect(): Promise<void> {
    if (this._connected !== undefined) {
      return;
    }
    const client = await this._client();
    const subscriber = client.duplicate();
    for (const each of [client, subscriber]) {
      each.on('error', (e: unknown) => {
        log.warn('redis connection failed', e instanceof Error ? e : undefined, {
          pubsub: this.name,
        });
      });
    }
    try {
      await client.connect();
      await subscriber.connect();
    } catch (e) {
      await Promise.allSettled([client, subscriber].filter((c) => c.isOpen).map((c) => c.close()));
      throw e;
    }
    this._connected = { client, subscriber };
  }

  protected async disconnect(): Promise<void> {
    const connected = this._connected;
    this._connected = undefined;
    if (connected !== undefined) {
      await Promise.allSettled(
        [connected.client, connected.subscriber].filter((c) => c.isOpen).map((c) => c.close()),
      );
    }
  }

  protected async sendPing(): Promise<void> {
    await this._ready().client.ping();
  }

  protected async send(channel: string, message: WireMessage): Promise<void> {
    const envelope: Envelope = { h: { ...message.headers }, v: message.value };
    await this._ready().client.publish(channel, JSON.stringify(envelope));
  }

  protected async listen(options: WireListenOptions): Promise<WireListener> {
    const { subscriber } = this._ready();
    const listener = (text: string, channel: string): void => {
      const envelope = open(text);
      if (envelope === undefined) {
        log.warn('a redis message is not a leyyo envelope', undefined, { channel });
        return;
      }
      options.onMessage(channel, { value: envelope.v, headers: envelope.h });
    };
    const channels = [...options.channels];
    // Redis's * matches dots too; the base keeps only the channels of one segment.
    const patterns = [...options.patterns];
    if (channels.length > 0) {
      await subscriber.subscribe(channels, listener);
    }
    if (patterns.length > 0) {
      await subscriber.pSubscribe(patterns, listener);
    }
    return {
      stop: async () => {
        if (!subscriber.isOpen) {
          return;
        }
        if (channels.length > 0) {
          await subscriber.unsubscribe(channels, listener);
        }
        if (patterns.length > 0) {
          await subscriber.pUnsubscribe(patterns, listener);
        }
      },
    };
  }

  /** A new client: a duplicate of the shared cache's, or one of the own options or `REDIS_URL`. */
  private async _client(): Promise<RedisClient> {
    if (this._share !== undefined) {
      const given = this._share;
      const shared: unknown =
        typeof given === 'string'
          ? cache.get(given)
          : given instanceof Token
            ? container.get(given)
            : given;
      if (!(shared instanceof RedisCache)) {
        throw new DeveloperError(
          'leyyo.pubsub.redis.not-a-redis-cache',
          'Only a Redis cache of @leyyo/cache-redis can be shared',
          { pubsub: this.name, ...(given instanceof Token ? { token: given.toString() } : {}) },
        );
      }
      await shared.connect();
      return shared.native.duplicate();
    }
    const url = this._options?.url ?? config.get(RedisConfig).url;
    if (url === undefined) {
      throw new DeveloperError(
        'leyyo.pubsub.redis.missing-url',
        'Give a Redis URL in .redis({ url }), REDIS_URL or .share(cache)',
        { pubsub: this.name },
      );
    }
    return createClient({ ...this._options, url, disableOfflineQueue: true });
  }

  private _ready(): Connected {
    if (this._connected === undefined) {
      throw new DeveloperError(
        'leyyo.pubsub.redis.not-connected',
        'The Redis client exists once the connection is opened',
        { pubsub: this.name },
      );
    }
    return this._connected;
  }
}
