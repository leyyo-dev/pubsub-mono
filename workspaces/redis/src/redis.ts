import { closing, DeveloperError, logger, timeLimits, type HookSet } from '@leyyo/core';
import { cache, CacheQuotaError, CacheServerError, CacheUnavailableError } from '@leyyo/cache';
import {
  CacheRedis,
  redisSingleServer,
  type CacheRedisSetup,
  type RedisClient,
} from '@leyyo/cache-redis';
import {
  pubsubEnvelope,
  PubsubAuthenticationError,
  PubsubBase,
  type PubsubErrorClass,
  PubsubQuotaError,
  PubsubSetup,
  PubsubTimeoutError,
  PubsubUnavailableError,
  type PubsubHook,
  type PubsubSettings,
  type WireListener,
  type WireListenOptions,
  type WireMessage,
} from '@leyyo/pubsub';
import { PubsubRedisConfig, type PubsubRedisOptions } from './config/redis.config.ts';

/** The options of node-redis's `createClient`, as `@leyyo/cache-redis` takes them. */
export type RedisClientOptions = Parameters<CacheRedisSetup['native']>[0];

/** The library's own options of `.native(...)`: those of node-redis's `createClient`. */
export interface PubsubRedisNative {
  /** The options of node-redis's `createClient` for a connection of its own. */
  readonly client?: RedisClientOptions;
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

/** The connections of the server. */
interface Connections {
  /** Publishes: the client of the cache connection, shared or own. */
  readonly root: CacheRedis;
  readonly isOwned: boolean;
  /** Listens; a connection in subscriber mode takes no other commands. */
  readonly subscriber: RedisClient;
}

const log = logger.named('leyyo.pubsub.PubsubRedis');

/**
 * The longest wait for the answer of one command, within `callTimeoutMs`. node-redis bounds only
 * the wait before a command is written: a half-open socket would hold it until the system gives up.
 */
const ANSWER_MS = 5000;
/**
 * How often the listening client pings while it is idle, and how long its socket may stay silent
 * after a ping before it reconnects and subscribes again. `.native({ client })` wins.
 */
const LISTENER_PING_MS = 10_000;
const LISTENER_ANSWER_MS = 10_000;

/**
 * The start of a Redis reply for a limit of the server: no memory left under `maxmemory` (OOM), the
 * `maxclients` reached.
 */
const QUOTA_REPLY = /^(OOM\b|ERR max number of clients reached)/;
/**
 * The replies of refused credentials or a missing grant: `NOAUTH` (no login), `WRONGPASS` (a wrong
 * user or password), `NOPERM` (an ACL that does not allow the command or the channel).
 */
const AUTH_REPLY = /^(NOAUTH|WRONGPASS|NOPERM)\b/;

/**
 * A pub/sub connection on Redis through the node-redis of `@leyyo/cache-redis`:
 * `PubsubRedis.create().configure(PUBSUB_REDIS_CONFIG).attach()` reads `PUBSUB_REDIS_*`,
 * `.configure({ url })` takes the options. It publishes on a `CacheRedis` (an attached one with
 * the same `url` and `prefix` and no `.native(...)`, or one of its own) and listens on a copy of
 * its client. It runs on one Redis server only (no Redis Sentinel): pub/sub does not span the shards of
 * a Redis Cluster, and a proxy does not pass it, so either is the developer error
 * `leyyo.cache.redis.not-single-server` when the connection opens. Messages travel as a JSON
 * envelope with their headers.
 */
export class PubsubRedis extends PubsubBase<RedisClient, PubsubRedisOptions> {
  private readonly _library: PubsubRedisNative;
  private _connected: Connections | undefined;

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

  /**
   * The client that publishes.
   * @throws {DeveloperError} `leyyo.pubsub.not-open` before `connect`.
   */
  get native(): RedisClient {
    // Without .cluster() or .proxy() the client of the cache connection is a single server's.
    return this._ready().root.native as RedisClient;
  }

  /** Whether the connections are ready. */
  get isConnected(): boolean {
    const connected = this._connected;
    if (connected === undefined) {
      return false;
    }
    return connected.root.isConnected && connected.subscriber.isReady;
  }

  /**
   * Opens the connections: shares an attached cache connection with the same parameters or opens
   * one of its own, checks that its server is a single one, then opens a copy of its client to
   * listen on.
   * @throws {ConfigLoadError} when the config of the connection is missing or wrong;
   * {DeveloperError} `leyyo.pubsub.ambiguous-share` when several cache connections match,
   * `leyyo.cache.redis.not-single-server` when the server is a Redis Cluster or a proxy (the
   * shared connection's `.cluster()` / `.proxy()`, or what the server answers).
   */
  protected async open(signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted();
    if (this._connected !== undefined) {
      return;
    }
    const { url, prefix, insecure } = this.resolved();
    const user = { area: 'pubsub', name: this.name };
    // Its own connection asks the server what it is before it opens (`@leyyo/cache-redis`).
    const setup = CacheRedis.create(this.name)
      .configure({ url, prefix, insecure })
      .singleServer(user);
    const given = this._library.client;
    const own = (given === undefined ? setup : setup.native(given)).$leyyo.build();
    const attached = cache.list().filter((c): c is CacheRedis => c instanceof CacheRedis);
    const shared = this.shareOf(own, attached, 'cache');
    if (shared !== undefined) {
      // What the setup says comes first, before anything connects: pub/sub does not span the
      // shards of a cluster, and a proxy does not pass it.
      redisSingleServer.assertShareable(shared, user);
    }
    const root = shared ?? own;
    // A shared connection may not be open yet when this host starts first; opening it again is
    // nothing, and its own host closes it.
    let subscriber: RedisClient | undefined;
    let closingRoot: Promise<void> | undefined;
    const release = (): Promise<void> | undefined => {
      if (subscriber?.isOpen === true) {
        subscriber.destroy();
      }
      if (shared === undefined) {
        closingRoot ??= closing.quietly(() => own.close(), {
          area: 'pubsub',
          tech: 'redis',
          what: 'opening root',
        });
      }
      return closingRoot;
    };
    const onAbort = (): void => {
      void release();
    };
    signal?.addEventListener('abort', onAbort, { once: true });
    try {
      await root.connect();
      signal?.throwIfAborted();
      // The connection is set up as a single server (checked above), so its client is a single
      // one; a shared one is asked what it is (an own one asked before it opened).
      const client = root.native as RedisClient;
      if (shared !== undefined) {
        await redisSingleServer.verify(client, user);
      }
      signal?.throwIfAborted();
      subscriber = this._listenerOf(client);
      this._watch(subscriber);
      await subscriber.connect();
      signal?.throwIfAborted();
      this._connected = { root, isOwned: shared === undefined, subscriber };
    } catch (e) {
      await release();
      // The connect of `@leyyo/cache-redis` fails with an error of the cache; the error of node-redis
      // below it is classified as one of the pub/sub area.
      const isCache =
        e instanceof CacheUnavailableError ||
        e instanceof CacheServerError ||
        e instanceof CacheQuotaError;
      throw isCache ? (e.$causes[0] ?? e) : e;
    } finally {
      signal?.removeEventListener('abort', onAbort);
    }
  }

  protected async disconnect(signal?: AbortSignal): Promise<void> {
    const connected = this._connected;
    this._connected = undefined;
    if (connected === undefined) {
      return;
    }
    const { subscriber, root, isOwned } = connected;
    const abort = (): void => {
      // Graceful close marks the client closed before the socket finishes draining.
      try {
        subscriber.destroy();
      } catch (e) {
        log.warn('redis subscriber could not be force-closed', e, { pubsub: this.name });
      }
      // An own root whose close stalls is torn down too; a shared one belongs to its host.
      if (isOwned) {
        try {
          const client = root.native as RedisClient;
          if (client.isOpen) {
            client.destroy();
          }
        } catch (e) {
          log.warn('redis root client could not be force-closed', e, { pubsub: this.name });
        }
      }
    };
    const closeSubscriber = async (): Promise<void> => {
      if (signal?.aborted) {
        abort();
      } else if (subscriber.isOpen) {
        await subscriber.close();
      }
    };
    signal?.addEventListener('abort', abort, { once: true });
    try {
      const results = await Promise.allSettled([
        isOwned ? root.close() : undefined,
        closeSubscriber(),
      ]);
      const failed = results.find((result) => result.status === 'rejected');
      if (failed !== undefined) {
        throw this.mapError(failed.reason, 'close');
      }
    } finally {
      signal?.removeEventListener('abort', abort);
    }
  }

  protected async sendPing(): Promise<void> {
    await this._answered('ping', (client) => client.ping());
  }

  /**
   * A Redis limit (an `OOM` reply, `maxclients` reached) is `PubsubQuotaError`, a command that ran
   * out of time (the client's `TimeoutError`) `PubsubTimeoutError`, a `NOAUTH`, `WRONGPASS` or
   * `NOPERM` reply `PubsubAuthenticationError`. The rest is `PubsubUnavailableError`.
   */
  protected override errorClassOf(e: unknown): PubsubErrorClass | undefined {
    if (!(e instanceof Error)) {
      return undefined;
    }
    // The client's errors carry no name of their own; their class tells them apart.
    if (e.constructor.name === 'TimeoutError' || e.name === 'TimeoutError') {
      return PubsubTimeoutError;
    }
    return QUOTA_REPLY.test(e.message)
      ? PubsubQuotaError
      : AUTH_REPLY.test(e.message)
        ? PubsubAuthenticationError
        : undefined;
  }

  protected async send(channel: string, message: WireMessage): Promise<void> {
    const text = pubsubEnvelope.pack(message);
    await this._answered('publish', (client) => client.publish(channel, text));
  }

  protected async listen(options: WireListenOptions): Promise<WireListener> {
    const signal = options.signal;
    signal?.throwIfAborted();
    const { subscriber } = this._ready();
    const listener = (text: string, channel: string): void => {
      const message = pubsubEnvelope.unpack(text);
      if (message === undefined) {
        log.warn('a redis message is not a leyyo envelope', undefined, { channel });
        return;
      }
      options.onMessage(channel, message);
    };
    const channels = [...options.channels];
    // Redis's * matches dots too; the base keeps only the channels of one segment.
    const patterns = [...options.patterns];
    let hasChannels = false;
    let hasPatterns = false;
    const stop = async (): Promise<void> => {
      if (!subscriber.isOpen) {
        return;
      }
      await Promise.all([
        hasChannels ? subscriber.unsubscribe(channels, listener) : undefined,
        hasPatterns ? subscriber.pUnsubscribe(patterns, listener) : undefined,
      ]);
    };
    try {
      if (channels.length > 0) {
        await subscriber.subscribe(channels, listener);
        hasChannels = true;
        signal?.throwIfAborted();
      }
      if (patterns.length > 0) {
        await subscriber.pSubscribe(patterns, listener);
        hasPatterns = true;
        signal?.throwIfAborted();
      }
    } catch (error) {
      await stop().catch((cleanup: unknown) => {
        log.warn('a failed or cancelled Redis subscription could not be released', cleanup, {
          pubsub: this.name,
        });
      });
      throw error;
    }
    return {
      stop,
      // The client subscribes again by itself once it reconnects; a new subscriber client (the
      // connection opened again) never had these subscriptions.
      isRunning: () => subscriber.isReady && this._connected?.subscriber === subscriber,
    };
  }

  /**
   * Runs one command of the publishing client; without an answer in time the server counts as
   * unavailable. The command may still run there, so a publish tried again may arrive twice.
   */
  private async _answered(
    op: string,
    command: (client: RedisClient) => Promise<unknown>,
  ): Promise<void> {
    const { root } = this._ready();
    const callTimeoutMs = this.resolved().callTimeoutMs ?? 0;
    const timeoutMs = callTimeoutMs > 0 ? Math.min(callTimeoutMs, ANSWER_MS) : ANSWER_MS;
    const answer = command(root.native as RedisClient);
    if (!(await timeLimits.outlasts(answer, timeoutMs))) {
      await answer;
      return;
    }
    answer.catch(() => undefined);
    // The ping of the cache connection has a limit that replaces a client that hangs.
    root.ping().catch(() => undefined);
    throw new PubsubUnavailableError({
      connection: this.name,
      driver: this.tech,
      op,
      reason: 'no-answer',
      timeoutMs,
    });
  }

  /** A copy of the client to listen on, which notices by itself that its server fell silent. */
  private _listenerOf(client: RedisClient): RedisClient {
    const options = client.options;
    const pingInterval = options.pingInterval ?? LISTENER_PING_MS;
    return client.duplicate({
      pingInterval,
      socket: {
        socketTimeout: pingInterval + LISTENER_ANSWER_MS,
        // The library's own strategy gives up for good after a socket timeout.
        reconnectStrategy: (retries: number) =>
          Math.min(2 ** retries * 50, 2000) + Math.floor(Math.random() * 200),
        ...options.socket,
      },
    });
  }

  /** Logs the errors of a client instead of letting them crash the process. */
  private _watch(client: RedisClient): void {
    client.on('error', (e: unknown) => {
      log.warn('redis connection failed', e instanceof Error ? e : undefined, {
        pubsub: this.name,
      });
    });
  }

  private _ready(): Connections {
    if (this._connected === undefined) {
      throw new DeveloperError(
        'leyyo.pubsub.not-open',
        'The Redis clients exist once the connection is opened',
        {
          connection: this.name,
          driver: this.tech,
          hint: 'The connection opens at bootstrap when it has subscribers or is eager, else on its first publish; before that it has no Redis clients.',
          fix: 'Await pubsub.connect() before reading .native, read it after a publish, or open the connection at start with .configure({ eager: true }) (PUBSUB_REDIS_EAGER=true).',
        },
      );
    }
    return this._connected;
  }
}
