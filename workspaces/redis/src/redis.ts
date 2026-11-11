import { DeveloperError, logger, type HookSet } from '@leyyo/core';
import { cache } from '@leyyo/cache';
import {
  CacheRedis,
  createCluster,
  type CacheRedisSetup,
  type RedisClient,
  type RedisClusterClient,
  type RedisClusterOptions,
} from '@leyyo/cache-redis';
import {
  PubsubBase,
  PubsubSetup,
  type PubsubHook,
  type PubsubSettings,
  type WireListener,
  type WireListenOptions,
  type WireMessage,
} from '@leyyo/pubsub';
import { PubsubRedisConfig, type PubsubRedisOptions } from './config/redis.config.ts';
import { redisEnvelope } from './redis-envelope.ts';

/** The options of node-redis's `createClient`, as `@leyyo/cache-redis` takes them. */
export type RedisClientOptions = Parameters<CacheRedisSetup['native']>[0];

/**
 * The library's own options of `.native(...)`: those of node-redis's `createClient` for a single
 * server, and those of `createCluster` for a cluster (`nodeAddressMap`, `defaults`, ...; its root
 * node is the `url` of the options).
 */
export interface PubsubRedisNative {
  readonly client?: RedisClientOptions;
  readonly cluster?: Omit<RedisClusterOptions, 'rootNodes'>;
}

/**
 * The setup of `PubsubRedis`: `.configure(...)`, `.native(...)` with the options of node-redis,
 * `.attach()`.
 */
export class PubsubRedisSetup extends PubsubSetup<
  PubsubRedis,
  PubsubRedisOptions,
  PubsubRedisOptions,
  PubsubRedisNative
> {}

/** The connections of a single server. */
interface Single {
  readonly kind: 'single';
  /** Publishes: the client of the cache connection, shared or own. */
  readonly root: CacheRedis;
  readonly isOwned: boolean;
  /** Listens; a connection in subscriber mode takes no other commands. */
  readonly subscriber: RedisClient;
}

/** The client of a cluster. */
interface Cluster {
  readonly kind: 'cluster';
  readonly cluster: RedisClusterClient;
}

const log = logger.named('leyyo.pubsub.redis');

/**
 * A pub/sub connection on Redis through the node-redis of `@leyyo/cache-redis`:
 * `PubsubRedis.create().configure(PUBSUB_REDIS_CONFIG).attach()` reads `PUBSUB_REDIS_*`,
 * `.configure({ url })` takes the options. On a single server it publishes on a `CacheRedis` (an
 * attached one with the same `url` and `prefix` and no `.native(...)`, or one of its own) and
 * listens on a copy of its client. With `isCluster` it uses sharded channels (`SPUBLISH` /
 * `SSUBSCRIBE`) of the cluster that `url` is a node of: a channel lives on the shard of its slot,
 * and there are no patterns. Messages travel as a JSON envelope with their headers.
 */
export class PubsubRedis extends PubsubBase<RedisClient | RedisClusterClient, PubsubRedisOptions> {
  private readonly _library: PubsubRedisNative;
  private _connected: Single | Cluster | undefined;

  /** The setup of a Redis pub/sub connection. */
  static create(name?: string): PubsubRedisSetup {
    return new PubsubRedisSetup(
      name,
      (settings, n, library, hooks) => new PubsubRedis(n, settings, library, hooks),
      PubsubRedisConfig,
    );
  }

  protected constructor(
    name: string,
    settings: PubsubSettings<PubsubRedisOptions, PubsubRedisOptions>,
    library: PubsubRedisNative | undefined,
    hooks?: HookSet<PubsubHook>,
  ) {
    super('redis', name, settings, library, hooks);
    this._library = library ?? {};
  }

  /** Sharded channels of a cluster have no patterns. */
  override get hasPatterns(): boolean {
    return this.resolved().isCluster !== true;
  }

  /**
   * The client that publishes, or the cluster client.
   * @throws {DeveloperError} `leyyo.pubsub.not-open` before `connect`.
   */
  get native(): RedisClient | RedisClusterClient {
    const connected = this._ready();
    return connected.kind === 'cluster' ? connected.cluster : connected.root.native;
  }

  /** Whether the connections are ready. */
  get isConnected(): boolean {
    const connected = this._connected;
    if (connected === undefined) {
      return false;
    }
    return connected.kind === 'cluster'
      ? connected.cluster.isReady
      : connected.root.isConnected && connected.subscriber.isReady;
  }

  /**
   * Opens the connections: on a single server it shares an attached cache connection with the
   * same parameters or opens one of its own, then a copy of its client to listen on; on a cluster
   * the cluster client, which finds the nodes from `url`.
   * @throws {ConfigLoadError} when the config of the connection is missing or wrong;
   * {DeveloperError} `leyyo.pubsub.ambiguous-share` when several cache connections match.
   */
  protected async open(): Promise<void> {
    if (this._connected !== undefined) {
      return;
    }
    const { url, prefix, isCluster } = this.resolved();
    if (isCluster === true) {
      this._connected = { kind: 'cluster', cluster: await this._openCluster(url) };
      return;
    }
    const setup = CacheRedis.create(this.name).configure({ url, prefix });
    const given = this._library.client;
    const own = (given === undefined ? setup : setup.native(given)).$leyyo.build();
    const attached = cache.list().filter((c): c is CacheRedis => c instanceof CacheRedis);
    const shared = this.shareOf(own, attached, 'cache');
    const root = shared ?? own;
    // A shared connection may not be open yet when this host starts first; opening it again is
    // nothing, and its own host closes it.
    await root.connect();
    const client = root.native;
    if ('masters' in client) {
      throw new DeveloperError(
        'leyyo.pubsub.cluster-cache',
        'A pub/sub connection on one server cannot share a cache connection of a Redis Cluster',
        {
          pubsub: this.name,
          hint: 'The shared cache connection is a Redis Cluster (.cluster()); a pub/sub connection on one server would listen on a copy of its client, which has no plain channels on a cluster.',
          fix: 'Set isCluster on the pub/sub connection (PUBSUB_REDIS_IS_CLUSTER=true, or .configure({ url, isCluster: true })) so it uses the sharded channels of the cluster.',
        },
      );
    }
    const subscriber = client.duplicate();
    this._watch(subscriber);
    try {
      await subscriber.connect();
    } catch (e) {
      if (shared === undefined) {
        await own.close();
      }
      throw e;
    }
    this._connected = { kind: 'single', root, isOwned: shared === undefined, subscriber };
  }

  protected async disconnect(): Promise<void> {
    const connected = this._connected;
    this._connected = undefined;
    if (connected === undefined) {
      return;
    }
    if (connected.kind === 'cluster') {
      if (connected.cluster.isOpen) {
        await connected.cluster.close();
      }
      return;
    }
    if (connected.subscriber.isOpen) {
      await connected.subscriber.close();
    }
    // A shared cache connection belongs to its own host; only the one this connection opened is
    // closed.
    if (connected.isOwned) {
      await connected.root.close();
    }
  }

  protected async sendPing(): Promise<void> {
    const connected = this._ready();
    if (connected.kind === 'cluster') {
      await connected.cluster.sendCommand(undefined, true, ['PING']);
    } else {
      await connected.root.native.ping();
    }
  }

  protected async send(channel: string, message: WireMessage): Promise<void> {
    const connected = this._ready();
    const text = redisEnvelope.pack(message);
    if (connected.kind === 'cluster') {
      await connected.cluster.sPublish(channel, text);
    } else {
      await connected.root.native.publish(channel, text);
    }
  }

  protected async listen(options: WireListenOptions): Promise<WireListener> {
    const connected = this._ready();
    const listener = (text: string, channel: string): void => {
      const message = redisEnvelope.unpack(text);
      if (message === undefined) {
        log.warn('a redis message is not a leyyo envelope', undefined, { channel });
        return;
      }
      options.onMessage(channel, message);
    };
    const channels = [...options.channels];
    if (connected.kind === 'cluster') {
      const { cluster } = connected;
      await cluster.sSubscribe(channels, listener);
      return {
        stop: async () => {
          if (cluster.isOpen) {
            await cluster.sUnsubscribe(channels, listener);
          }
        },
      };
    }
    const { subscriber } = connected;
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

  /** Opens the cluster client with `url` as its root node and its user for every node. */
  private async _openCluster(url: string): Promise<RedisClusterClient> {
    const { username, password } = new URL(url);
    const given = this._library.cluster;
    const cluster: RedisClusterClient = createCluster({
      ...given,
      rootNodes: [{ url }],
      defaults: {
        ...given?.defaults,
        ...(username === '' ? {} : { username: decodeURIComponent(username) }),
        ...(password === '' ? {} : { password: decodeURIComponent(password) }),
        disableOfflineQueue: true,
      },
    });
    cluster.on('error', (e: unknown) => {
      log.warn('redis cluster connection failed', e instanceof Error ? e : undefined, {
        pubsub: this.name,
      });
    });
    try {
      await cluster.connect();
    } catch (e) {
      cluster.destroy();
      throw e;
    }
    return cluster;
  }

  /** Logs the errors of a client instead of letting them crash the process. */
  private _watch(client: RedisClient): void {
    client.on('error', (e: unknown) => {
      log.warn('redis connection failed', e instanceof Error ? e : undefined, {
        pubsub: this.name,
      });
    });
  }

  private _ready(): Single | Cluster {
    if (this._connected === undefined) {
      throw new DeveloperError(
        'leyyo.pubsub.not-open',
        'The Redis clients exist once the connection is opened',
        {
          pubsub: this.name,
          hint: 'The connection opens at bootstrap; before that it has no Redis clients.',
          fix: 'Use the connection after the application has started (in a handler or an @OnReady method), not while modules load or in a constructor; check isConnected when unsure.',
        },
      );
    }
    return this._connected;
  }
}
