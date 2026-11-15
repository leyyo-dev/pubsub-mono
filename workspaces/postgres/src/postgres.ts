import { DeveloperError, logger, type HookSet } from '@leyyo/core';
import {
  pubsubEnvelope,
  PubsubBase,
  type PubsubErrorClass,
  PubsubMessageTooLargeError,
  PubsubQuotaError,
  PubsubSetup,
  PubsubTimeoutError,
  type PubsubHook,
  type PubsubSettings,
  type WireListener,
  type WireListenOptions,
  type WireMessage,
} from '@leyyo/pubsub';
import { sqls } from '@leyyo/sql';
import { SqlPostgres, type SqlPostgresOptions } from '@leyyo/sql-postgres';
import { PubsubPostgresConfig, type PubsubPostgresOptions } from './config/postgres.config.ts';

/** The pg pool of a PostgreSQL database. */
type PgPool = SqlPostgres['native'];

/** A pg client taken from the pool: the promise form of `Pool.connect`. */
type ListenClient = PgPool['connect'] extends { (): Promise<infer C>; (callback: never): void }
  ? C
  : never;

/**
 * The setup of `PubsubPostgres`: `.configure(...)` and `.attach()`; it takes no `.native(...)`.
 */
export class PubsubPostgresSetup extends PubsubSetup<PubsubPostgres, PubsubPostgresOptions> {}

/** The longest channel name PostgreSQL keeps (NAMEDATALEN - 1); longer ones are cut. */
const MAX_CHANNEL_BYTES = 63;
/** A NOTIFY payload is shorter than 8000 bytes. */
const MAX_PAYLOAD_BYTES = 7999;
/** The first wait before a broken listener is taken again; it doubles up to the next one. */
const RETRY_DELAY_MS = 500;
const MAX_RETRY_DELAY_MS = 30_000;

const log = logger.named('leyyo.pubsub.postgres');

/**
 * SQLSTATEs of a limit of the server: too many connections (53300), configuration limit exceeded
 * (53400), out of memory (53200), the queue of notifications full (54000).
 */
const QUOTA_STATES = new Set(['53300', '53400', '53200', '54000']);
/** SQLSTATEs of a statement that ran out of time: canceled (57014), a lock not available (55P03). */
const TIMEOUT_STATES = new Set(['57014', '55P03']);

/**
 * A pub/sub connection on PostgreSQL's LISTEN / NOTIFY, over a connection of `@leyyo/sql-postgres`:
 * `PubsubPostgres.create().configure(PUBSUB_POSTGRES_CONFIG).attach()` reads `PUBSUB_POSTGRES_*`,
 * `.configure({ host, database, user, password })` takes the options; for services that have
 * PostgreSQL and no Redis. At bootstrap it shares an attached `SqlPostgres` with the same
 * connection parameters (and no `.native(...)`), or opens one of its own. It publishes through the
 * pool and listens on one client taken from it; when
 * that client breaks, another is taken (waits from 0.5 s doubling up to 30 s) and listens on the
 * same channels again; what was sent meanwhile is lost, as pub/sub allows. Channels are exact (no
 * patterns), at most 63 bytes; a message with its headers stays under 8000 bytes. A notification
 * is delivered when its transaction commits.
 */
export class PubsubPostgres extends PubsubBase<PgPool, PubsubPostgresOptions> {
  private _database: SqlPostgres | undefined;
  private _isOwned = false;
  private _client: ListenClient | undefined;
  private readonly _channels = new Map<string, Set<WireListenOptions>>();
  private _retry: NodeJS.Timeout | undefined;
  private _isClosing = false;
  /** The open under way, so two callers never open twice. */
  private _opening: Promise<void> | undefined;
  /** The take of a listening client under way: an open and a retake share it, never take two. */
  private _taking: Promise<void> | undefined;

  /** The setup of a PostgreSQL pub/sub connection. */
  static create(name?: string): PubsubPostgresSetup {
    return new PubsubPostgresSetup(
      name,
      (settings, n, _library, hooks) => new PubsubPostgres(n, settings, hooks),
      PubsubPostgresConfig,
    );
  }

  protected constructor(
    name: string,
    settings: PubsubSettings<PubsubPostgresOptions, PubsubPostgresOptions>,
    hooks?: HookSet<PubsubHook>,
  ) {
    super('postgres', name, settings, undefined, hooks);
  }

  /**
   * The pg pool of the database.
   * @throws {DeveloperError} `leyyo.pubsub.not-open` before `connect`.
   */
  get native(): PgPool {
    return this._ready().database.native;
  }

  /** Whether the database is open and a client listens; `false` while a broken one is replaced. */
  get isConnected(): boolean {
    return this._client !== undefined && this._database?.isConnected === true;
  }

  /** PostgreSQL has no pattern channels. */
  override get hasPatterns(): boolean {
    return false;
  }

  /**
   * Shares an attached PostgreSQL connection with the same parameters, or opens one of its own,
   * then takes a client to listen on.
   * @throws {ConfigLoadError} when the config of the connection is missing or wrong;
   * {DeveloperError} `leyyo.pubsub.ambiguous-share` when several attached connections match.
   */
  protected open(): Promise<void> {
    if (this._client !== undefined) {
      return Promise.resolve();
    }
    this._opening ??= this._open().finally(() => {
      this._opening = undefined;
    });
    return this._opening;
  }

  /**
   * Opens the database once; while it is open and its listener is being taken again (a probe of
   * the host), it only joins that take.
   */
  private async _open(): Promise<void> {
    if (this._database === undefined) {
      const own = SqlPostgres.create(this.name).configure(this._serverOf()).$leyyo.build();
      const attached = sqls.list().filter((d): d is SqlPostgres => d instanceof SqlPostgres);
      const shared = this.shareOf(own, attached, 'sql');
      const database = shared ?? own;
      // A shared connection may not be open yet when this host starts first; opening it again is
      // nothing, and its own host closes it.
      await database.connect();
      this._isClosing = false;
      this._database = database;
      this._isOwned = shared === undefined;
    }
    await this._takeOnce();
  }

  /**
   * Takes the listening client, one take at a time; a client taken when another listens already,
   * or after the connection closed, goes back to the pool.
   */
  private _takeOnce(): Promise<void> {
    this._taking ??= (async () => {
      const database = this._database;
      if (this._client !== undefined || database === undefined) {
        return;
      }
      const client = await this._take(database);
      // Read anew after the await: an open or a retake may have installed one meanwhile.
      if (this._isClosing || this._database !== database || this._hasClient()) {
        this._release(client);
        return;
      }
      this._client = client;
    })().finally(() => {
      this._taking = undefined;
    });
    return this._taking;
  }

  protected async disconnect(): Promise<void> {
    this._isClosing = true;
    clearTimeout(this._retry);
    this._retry = undefined;
    // A take under way gives its client back once it sees the close.
    await this._opening?.catch(() => undefined);
    await this._taking?.catch(() => undefined);
    const client = this._client;
    this._client = undefined;
    this._channels.clear();
    const database = this._database;
    const isOwned = this._isOwned;
    this._database = undefined;
    this._isOwned = false;
    // The listening client goes back to the pool destroyed, so its LISTENs end with it; a shared
    // connection belongs to its own host, only the one this connection opened is closed.
    if (client !== undefined) {
      this._release(client);
    }
    if (isOwned) {
      await database?.close();
    }
  }

  protected async sendPing(): Promise<void> {
    await this._ready().database.native.query('SELECT 1');
  }

  /**
   * A limit of the server (too many connections, out of memory, the notification queue full) is
   * `PubsubQuotaError`, a statement that ran out of time `PubsubTimeoutError`, by SQLSTATE. The
   * rest is `PubsubUnavailableError`.
   */
  protected override errorClassOf(e: unknown): PubsubErrorClass | undefined {
    const code = typeof e === 'object' && e !== null ? (e as { code?: unknown }).code : undefined;
    if (typeof code !== 'string') {
      return undefined;
    }
    return QUOTA_STATES.has(code)
      ? PubsubQuotaError
      : TIMEOUT_STATES.has(code)
        ? PubsubTimeoutError
        : undefined;
  }

  protected async send(channel: string, message: WireMessage): Promise<void> {
    this._checkLength(channel);
    // NOTIFY has no headers: they travel in the envelope.
    const payload = pubsubEnvelope.pack(message);
    const bytes = Buffer.byteLength(payload);
    if (bytes > MAX_PAYLOAD_BYTES) {
      throw new PubsubMessageTooLargeError({
        pubsub: this.name,
        bytes,
        limitBytes: MAX_PAYLOAD_BYTES,
      });
    }
    await this._ready().database.native.query('SELECT pg_notify($1, $2)', [channel, payload]);
  }

  protected async listen(options: WireListenOptions): Promise<WireListener> {
    const { client } = this._ready();
    options.channels.forEach((c) => {
      this._checkLength(c);
    });
    for (const channel of options.channels) {
      const listeners = this._channels.get(channel) ?? new Set();
      if (listeners.size === 0) {
        await client.query(`LISTEN "${channel}"`);
      }
      listeners.add(options);
      this._channels.set(channel, listeners);
    }
    return {
      stop: async () => {
        for (const channel of options.channels) {
          const listeners = this._channels.get(channel);
          if (listeners?.delete(options) === true && listeners.size === 0) {
            this._channels.delete(channel);
            if (this._client === client) {
              await client.query(`UNLISTEN "${channel}"`);
            }
          }
        }
      },
    };
  }

  /** The connection parameters of the options: those of `@leyyo/sql-postgres` (`dsr.5.5`). */
  private _serverOf(): SqlPostgresOptions {
    const o = this.resolved();
    return {
      host: o.host,
      port: o.port,
      database: o.database,
      user: o.user,
      password: o.password,
      pool: o.pool,
      connectTimeoutMs: o.connectTimeoutMs,
      statementTimeoutMs: o.statementTimeoutMs,
      ssl: o.ssl,
    };
  }

  /** Takes a client from the pool that listens on the channels known so far. */
  private async _take(database: SqlPostgres): Promise<ListenClient> {
    const client: ListenClient = await database.native.connect();
    client.on('notification', (n) => {
      // Only the client that listens for the connection delivers, so a message never comes twice.
      if (this._client === client) {
        this._deliver(n.channel, n.payload ?? '');
      }
    });
    client.on('error', (e) => {
      this._lose(client, e);
    });
    client.on('end', () => {
      this._lose(client, undefined);
    });
    try {
      for (const channel of this._channels.keys()) {
        await client.query(`LISTEN "${channel}"`);
      }
    } catch (e) {
      this._release(client);
      throw e;
    }
    return client;
  }

  /** The listening client broke: drop it and take another one after a while. */
  private _lose(client: ListenClient, e: unknown): void {
    if (this._client !== client) {
      return;
    }
    this._client = undefined;
    this._release(client);
    log.warn(
      'the postgres listener broke; taking another one',
      e instanceof Error ? e : undefined,
      {
        pubsub: this.name,
      },
    );
    this._retake(RETRY_DELAY_MS);
  }

  /** Tries to take a listening client again after `delayMs`, waiting longer after each failure. */
  private _retake(delayMs: number): void {
    const database = this._database;
    if (this._isClosing || database === undefined) {
      return;
    }
    this._retry = setTimeout(() => {
      this._retry = undefined;
      if (this._database !== database) {
        return;
      }
      this._takeOnce().then(
        () => {
          if (this._client !== undefined) {
            log.info('the postgres listener is back', {
              pubsub: this.name,
              channels: this._channels.size,
            });
          }
        },
        (e: unknown) => {
          log.warn(
            'the postgres listener could not be taken again',
            e instanceof Error ? e : undefined,
            {
              pubsub: this.name,
            },
          );
          this._retake(Math.min(delayMs * 2, MAX_RETRY_DELAY_MS));
        },
      );
    }, delayMs);
    // A wait for the database never keeps the process alive.
    this._retry.unref();
  }

  /** Whether a client listens for the connection. */
  private _hasClient(): boolean {
    return this._client !== undefined;
  }

  /** Gives a client back to the pool, destroyed; one given back already is left alone. */
  private _release(client: ListenClient): void {
    try {
      client.release(true);
    } catch {
      // Released once already, e.g. after it broke.
    }
  }

  private _deliver(channel: string, payload: string): void {
    const message = pubsubEnvelope.unpack(payload);
    if (message === undefined) {
      log.warn('a postgres notification is not a leyyo envelope', undefined, { channel });
      return;
    }
    for (const listener of this._channels.get(channel) ?? []) {
      listener.onMessage(channel, message);
    }
  }

  /**
   * Channels are identifiers; PostgreSQL would cut a longer one and mix channels up.
   * @throws {DeveloperError} `leyyo.pubsub.postgres.channel-too-long`.
   */
  private _checkLength(channel: string): void {
    if (Buffer.byteLength(channel) > MAX_CHANNEL_BYTES) {
      throw new DeveloperError(
        'leyyo.pubsub.postgres.channel-too-long',
        `A PostgreSQL channel is at most ${String(MAX_CHANNEL_BYTES)} bytes, the prefix included`,
        {
          pubsub: this.name,
          channel,
          hint: `PostgreSQL cuts a channel name at ${String(MAX_CHANNEL_BYTES)} bytes, so longer channels would mix up.`,
          fix: 'Shorten the channel or the channel prefix (channelPrefix, PUBSUB_POSTGRES_CHANNEL_PREFIX) so that both together stay within the limit.',
        },
      );
    }
  }

  private _ready(): { database: SqlPostgres; client: ListenClient } {
    const database = this._database;
    const client = this._client;
    if (database === undefined || client === undefined) {
      throw new DeveloperError(
        'leyyo.pubsub.not-open',
        'The PostgreSQL pub/sub works once it is connected',
        {
          pubsub: this.name,
          hint: 'The connection opens at bootstrap; before that it has no PostgreSQL client.',
          fix: 'Use the connection after the application has started (in a handler or an @OnReady method), not while modules load or in a constructor; check isConnected when unsure.',
        },
      );
    }
    return { database, client };
  }
}
