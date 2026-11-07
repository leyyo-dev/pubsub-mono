import { config, DeveloperError, logger } from '@leyyo/core';
import { createCluster, RedisConfig, type RedisClusterOptions } from '@leyyo/cache-redis';
import {
  PubSub,
  PubSubSetup,
  type PubSubSetupOptions,
  type WireListener,
  type WireListenOptions,
  type WireMessage,
} from '@leyyo/pubsub';
import { redisEnvelope } from './redis-envelope.ts';

/** Creates the cluster client; its return type names the client's type. */
const newCluster = (options: RedisClusterOptions) => createCluster(options);

/** The cluster client of node-redis. */
export type RedisClusterClient = ReturnType<typeof newCluster>;

/** Options a Redis Cluster pub/sub setup collects, by setup method. */
export interface RedisClusterPubSubSetupOptions extends PubSubSetupOptions {
  readonly cluster?: RedisClusterOptions;
}

/** The setup of `RedisClusterPubSub`: `.cluster(...)`, `.pubsub(...)`, `.attach()`. */
export class RedisClusterPubSubSetup extends PubSubSetup<
  RedisClusterPubSub,
  RedisClusterPubSubSetupOptions
> {
  /**
   * The options of node-redis's `createCluster` (`rootNodes`, `defaults`, `nodeAddressMap`),
   * passed through; Leyyo sets `disableOfflineQueue` in `defaults`.
   */
  cluster(options: RedisClusterOptions): this {
    return this.set('cluster', options);
  }
}

const log = logger.named('leyyo.pubsub.redis');

/**
 * A pub/sub connection to a Redis Cluster through sharded channels (`SPUBLISH` / `SSUBSCRIBE`), on
 * the node-redis of `@leyyo/cache-redis`: `RedisClusterPubSub.create().attach()` takes `REDIS_URL`
 * as its one root node (its user and password for every node) when it connects;
 * `.cluster({ rootNodes, defaults })` gives the nodes in code. A channel lives on the shard of its
 * slot, so a message never travels the whole cluster. Sharded channels have no patterns.
 */
export class RedisClusterPubSub extends PubSub<RedisClusterClient> {
  private readonly _options: RedisClusterOptions | undefined;
  private _cluster: RedisClusterClient | undefined;

  /** The setup of a Redis Cluster pub/sub connection. */
  static create(name?: string): RedisClusterPubSubSetup {
    return new RedisClusterPubSubSetup(name, (o, n) => new RedisClusterPubSub(n, o));
  }

  protected constructor(
    name: string | undefined,
    options: Readonly<RedisClusterPubSubSetupOptions>,
  ) {
    super('redis', name, options.pubsub);
    this._options = options.cluster;
  }

  /** Sharded channels have no patterns. */
  override readonly hasPatterns: boolean = false;

  /**
   * The cluster client.
   * @throws {DeveloperError} `leyyo.pubsub.redis.not-connected` before `connect`.
   */
  get native(): RedisClusterClient {
    return this._ready();
  }

  /** Whether the cluster client is ready. */
  get isConnected(): boolean {
    return this._cluster?.isReady ?? false;
  }

  /**
   * Opens the cluster client: it finds the nodes from the root ones.
   * @throws {DeveloperError} `leyyo.pubsub.redis.missing-nodes` when neither the code nor
   * `REDIS_URL` gives a root node.
   */
  async connect(): Promise<void> {
    if (this._cluster !== undefined) {
      return;
    }
    const cluster = newCluster(this._clusterOptions());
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
    this._cluster = cluster;
  }

  protected async disconnect(): Promise<void> {
    const cluster = this._cluster;
    this._cluster = undefined;
    if (cluster?.isOpen === true) {
      await cluster.close();
    }
  }

  protected async sendPing(): Promise<void> {
    await this._ready().sendCommand(undefined, true, ['PING']);
  }

  protected async send(channel: string, message: WireMessage): Promise<void> {
    await this._ready().sPublish(channel, redisEnvelope.pack(message));
  }

  protected async listen(options: WireListenOptions): Promise<WireListener> {
    const cluster = this._ready();
    const channels = [...options.channels];
    const listener = (text: string, channel: string): void => {
      const message = redisEnvelope.unpack(text);
      if (message === undefined) {
        log.warn('a redis message is not a leyyo envelope', undefined, { channel });
        return;
      }
      options.onMessage(channel, message);
    };
    await cluster.sSubscribe(channels, listener);
    return {
      stop: async () => {
        if (cluster.isOpen) {
          await cluster.sUnsubscribe(channels, listener);
        }
      },
    };
  }

  /** The options of the code, or `REDIS_URL` as the root node with its user for every node. */
  private _clusterOptions(): RedisClusterOptions {
    if (this._options !== undefined && this._options.rootNodes.length > 0) {
      return {
        ...this._options,
        defaults: { ...this._options.defaults, disableOfflineQueue: true },
      };
    }
    const url = config.get(RedisConfig).url;
    if (url === undefined) {
      throw new DeveloperError(
        'leyyo.pubsub.redis.missing-nodes',
        'Give the cluster nodes in .cluster({ rootNodes }) or a node in REDIS_URL',
        { pubsub: this.name },
      );
    }
    const { username, password } = new URL(url);
    return {
      ...this._options,
      rootNodes: [{ url }],
      defaults: {
        ...this._options?.defaults,
        ...(username === '' ? {} : { username: decodeURIComponent(username) }),
        ...(password === '' ? {} : { password: decodeURIComponent(password) }),
        disableOfflineQueue: true,
      },
    };
  }

  private _ready(): RedisClusterClient {
    if (this._cluster === undefined) {
      throw new DeveloperError(
        'leyyo.pubsub.redis.not-connected',
        'The Redis cluster client exists once the connection is opened',
        { pubsub: this.name },
      );
    }
    return this._cluster;
  }
}
