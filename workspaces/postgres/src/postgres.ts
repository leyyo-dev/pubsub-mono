import {
  backgroundWork,
  closing,
  DeveloperError,
  logger,
  type HookSet,
  type StopWork,
} from '@leyyo/core';
import {
  pubsubEnvelope,
  PubsubAuthenticationError,
  PubsubBase,
  type PubsubErrorClass,
  PubsubMessageTooLargeError,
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
import { sqls } from '@leyyo/sql';
import { SqlPostgres, type SqlPostgresOptions } from '@leyyo/sql-postgres';
import { retryTool } from '@leyyo/util-retry';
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

/** The limit of a statement without `callTimeoutMs`, as the base has it. */
const CALL_TIMEOUT_MS = 120_000;
/** The error of pg for a statement past its `query_timeout`; it has no code. */
const READ_TIMEOUT = 'Query read timeout';
/**
 * How often the listening client is asked whether its server still answers, and how long it has:
 * it only waits, so a server that fell silent (a frozen host, dropped packets) would never show.
 */
const LISTENER_CHECK_MS = 30_000;
const LISTENER_ANSWER_MS = 10_000;
/** The longest channel name PostgreSQL keeps (NAMEDATALEN - 1); longer ones are cut. */
const MAX_CHANNEL_BYTES = 63;
/** A NOTIFY payload is shorter than 8000 bytes. */
const MAX_PAYLOAD_BYTES = 7999;
/**
 * The waits before a broken listener is taken again (`retryTool` of `@leyyo/util-retry`): 0.5 s,
 * doubled after every failed take up to 30 s, spread by ±20 % so the pods that lost the server
 * together do not come back together.
 */
const RETAKE_RETRY = { times: 0, delayMs: 500, maxDelayMs: 30_000, jitter: 0.2 } as const;

const log = logger.named('leyyo.pubsub.PubsubPostgres');

/**
 * SQLSTATEs of a limit of the server: too many connections (53300), configuration limit exceeded
 * (53400), out of memory (53200), the queue of notifications full (54000).
 */
const QUOTA_STATES = new Set(['53300', '53400', '53200', '54000']);
/** SQLSTATEs of a statement that ran out of time: canceled (57014), a lock not available (55P03). */
const TIMEOUT_STATES = new Set(['57014', '55P03']);
/**
 * SQLSTATEs of refused credentials or a missing grant: `invalid_authorization_specification`
 * (28000), `invalid_password` (28P01), `insufficient_privilege` (42501).
 */
const AUTH_STATES = new Set(['28000', '28P01', '42501']);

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
  /** Cancels the planned retake of the listener (`backgroundWork.retryLater`). */
  private _cancelRetake: StopWork | undefined;
  private _isClosing = false;
  private _listenerAbort = new AbortController();
  /** The open under way, so two callers never open twice. */
  private _opening: { readonly done: Promise<void>; readonly signal: AbortSignal } | undefined;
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
  protected open(signal?: AbortSignal): Promise<void> {
    if (this._client !== undefined) {
      return Promise.resolve();
    }
    // One that was aborted (it was given up, its server silent) is not joined.
    if (this._opening === undefined || this._opening.signal.aborted) {
      if (this._isClosing) {
        this._listenerAbort = new AbortController();
        this._isClosing = false;
      }
      const lifetime = this._listenerAbort.signal;
      const openingSignal = signal === undefined ? lifetime : AbortSignal.any([signal, lifetime]);
      const done = this._open(openingSignal).finally(() => {
        if (this._opening?.done === done) {
          this._opening = undefined;
        }
      });
      this._opening = { done, signal: openingSignal };
    }
    return this._opening.done;
  }

  /**
   * Opens the database once; while it is open and its listener is being taken again (a probe of
   * the host), it only joins that take.
   */
  private async _open(signal: AbortSignal): Promise<void> {
    signal.throwIfAborted();
    if (this._database === undefined) {
      const own = SqlPostgres.create(this.name).configure(this._serverOf()).$leyyo.build();
      const attached = sqls.list().filter((d): d is SqlPostgres => d instanceof SqlPostgres);
      const shared = this.shareOf(own, attached, 'sql');
      const database = shared ?? own;
      // A shared connection may not be open yet when this host starts first; opening it again is
      // nothing, and its own host closes it.
      await this._connect(database, shared === undefined, signal);
      this._database = database;
      this._isOwned = shared === undefined;
    }
    await this._takeOnce(signal);
  }

  /**
   * Opens the database until `signal` aborts: pg waits without a limit for a server that accepts
   * and stays silent (without `connectTimeoutMs`). An own database is closed then.
   */
  private async _connect(
    database: SqlPostgres,
    isOwned: boolean,
    signal: AbortSignal,
  ): Promise<void> {
    const aborted = Promise.withResolvers<undefined>();
    const onAbort = (): void => {
      aborted.resolve(undefined);
    };
    signal.addEventListener('abort', onAbort, { once: true });
    try {
      const connecting = database.connect();
      connecting.catch(() => undefined);
      await Promise.race([connecting, aborted.promise]);
    } finally {
      signal.removeEventListener('abort', onAbort);
    }
    if (signal.aborted) {
      if (isOwned) {
        await closing.quietly(() => database.close(), {
          area: 'pubsub',
          tech: 'postgres',
          what: 'opening root',
        });
      }
      signal.throwIfAborted();
    }
  }

  /**
   * Takes the listening client, one take at a time; a client taken when another listens already,
   * or after the connection closed, goes back to the pool.
   */
  private _takeOnce(signal: AbortSignal): Promise<void> {
    if (this._taking !== undefined) {
      return this._taking;
    }
    const taking = (async () => {
      const database = this._database;
      if (this._client !== undefined || database === undefined) {
        return;
      }
      const client = await this._take(database, signal);
      // Read anew after the await: an open or a retake may have installed one meanwhile.
      if (signal.aborted || this._isClosing || this._database !== database || this._hasClient()) {
        this._release(client);
        signal.throwIfAborted();
        return;
      }
      this._client = client;
      this._watch(client);
    })().finally(() => {
      if (this._taking === taking) {
        this._taking = undefined;
      }
    });
    this._taking = taking;
    return taking;
  }

  protected async disconnect(): Promise<void> {
    this._isClosing = true;
    this._listenerAbort.abort(
      new PubsubUnavailableError({ connection: this.name, driver: this.tech, op: 'close' }),
    );
    this._cancelRetake?.();
    this._cancelRetake = undefined;
    // A pending checkout is released when it arrives. It need not block an owned pool close.
    this._taking = undefined;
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
    await this._ready().database.native.query(this._limited('SELECT 1'));
  }

  /**
   * A limit of the server (too many connections, out of memory, the notification queue full) is
   * `PubsubQuotaError`, a statement that ran out of time `PubsubTimeoutError`, refused credentials
   * or a missing grant `PubsubAuthenticationError`, by SQLSTATE. The rest is
   * `PubsubUnavailableError`.
   */
  protected override errorClassOf(e: unknown): PubsubErrorClass | undefined {
    const code = typeof e === 'object' && e !== null ? (e as { code?: unknown }).code : undefined;
    if (typeof code !== 'string') {
      return e instanceof Error && e.message === READ_TIMEOUT ? PubsubTimeoutError : undefined;
    }
    return QUOTA_STATES.has(code)
      ? PubsubQuotaError
      : TIMEOUT_STATES.has(code)
        ? PubsubTimeoutError
        : AUTH_STATES.has(code)
          ? PubsubAuthenticationError
          : undefined;
  }

  protected async send(channel: string, message: WireMessage): Promise<void> {
    this._checkLength(channel);
    // NOTIFY has no headers: they travel in the envelope.
    const payload = pubsubEnvelope.pack(message);
    const bytes = Buffer.byteLength(payload);
    if (bytes > MAX_PAYLOAD_BYTES) {
      throw new PubsubMessageTooLargeError({
        connection: this.name,
        driver: this.tech,
        bytes,
        limitBytes: MAX_PAYLOAD_BYTES,
      });
    }
    await this._ready().database.native.query(
      this._limited('SELECT pg_notify($1, $2)', [channel, payload]),
    );
  }

  /**
   * A statement pg gives up after `callTimeoutMs`: the base stops waiting then, but only pg's own
   * limit takes a connection that never answers (a half-open socket) out of the pool. Without it
   * each such call keeps a place of the pool, until none is left.
   */
  private _limited(
    text: string,
    values: readonly unknown[] = [],
    longestMs?: number,
  ): { readonly text: string; readonly values: unknown[]; readonly query_timeout: number } {
    const limitMs = this.resolved().callTimeoutMs ?? CALL_TIMEOUT_MS;
    return {
      text,
      values: [...values],
      // `0` is no limit, for the call and for pg.
      query_timeout:
        longestMs === undefined || (limitMs > 0 && limitMs < longestMs) ? limitMs : longestMs,
    };
  }

  protected async listen(options: WireListenOptions): Promise<WireListener> {
    const signal = options.signal;
    signal?.throwIfAborted();
    this._ready();
    options.channels.forEach((c) => {
      this._checkLength(c);
    });
    const stop = async (): Promise<void> => {
      for (const channel of options.channels) {
        const listeners = this._channels.get(channel);
        if (listeners?.delete(options) === true && listeners.size === 0) {
          this._channels.delete(channel);
          await this._client?.query(this._limited(`UNLISTEN "${channel}"`));
        }
      }
    };
    try {
      for (const channel of options.channels) {
        const listeners = this._channels.get(channel) ?? new Set();
        const isNew = listeners.size === 0;
        // Known before the LISTEN, so a client taken meanwhile (`_take`) listens on it too.
        listeners.add(options);
        this._channels.set(channel, listeners);
        if (isNew) {
          await this._listenOn(channel, signal);
          signal?.throwIfAborted();
        }
      }
    } catch (e) {
      await stop().catch(() => undefined);
      throw e;
    }
    // A broken listening client is taken again in the background, which LISTENs on every channel.
    return { stop, isRunning: () => this._hasClient() };
  }

  /**
   * LISTENs on the listening client. When the client was taken again during the LISTEN, the new
   * one may have missed the channel (its take read the channels before), so it LISTENs there too;
   * LISTEN twice changes nothing. Without a client the next take listens on it.
   */
  private async _listenOn(channel: string, signal?: AbortSignal): Promise<void> {
    let client = this._client;
    while (client !== undefined) {
      signal?.throwIfAborted();
      await client.query(this._limited(`LISTEN "${channel}"`));
      if (this._client === client) {
        return;
      }
      client = this._client;
    }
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
      // the exception from the transport policy goes with the server it is for; an unset one
      // (`PUBSUB_POSTGRES_INSECURE_REASON` missing) is none, and leaves the parameters as they are
      ...(o.insecure?.reason === undefined ? {} : { insecure: { reason: o.insecure.reason } }),
    };
  }

  /** Takes a client from the pool that listens on the channels known so far. */
  private async _take(database: SqlPostgres, signal: AbortSignal): Promise<ListenClient> {
    signal.throwIfAborted();
    const client: ListenClient = await database.native.connect();
    let released = false;
    const release = (): void => {
      if (!released) {
        released = true;
        this._release(client);
      }
    };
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
    signal.addEventListener('abort', release, { once: true });
    try {
      signal.throwIfAborted();
      for (const channel of this._channels.keys()) {
        await client.query(this._limited(`LISTEN "${channel}"`));
        signal.throwIfAborted();
      }
    } catch (e) {
      release();
      throw e;
    } finally {
      signal.removeEventListener('abort', release);
    }
    return client;
  }

  /**
   * Asks the listening client every `LISTENER_CHECK_MS` while it listens; one that does not answer
   * in time is lost, and another one is taken.
   */
  private _watch(client: ListenClient): void {
    let isAsking = false;
    const timer = setInterval(() => {
      if (this._client !== client) {
        clearInterval(timer);
        return;
      }
      if (isAsking) {
        return;
      }
      isAsking = true;
      client.query(this._limited('SELECT 1', [], LISTENER_ANSWER_MS)).then(
        () => {
          isAsking = false;
        },
        (e: unknown) => {
          clearInterval(timer);
          this._lose(client, e);
        },
      );
    }, LISTENER_CHECK_MS);
    timer.unref();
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
    this._retake(1);
  }

  /**
   * Tries to take a listening client again after the wait of its `attempt`-th try
   * (`RETAKE_RETRY`), waiting longer after each failure.
   */
  private _retake(attempt: number): void {
    const database = this._database;
    if (this._isClosing || database === undefined) {
      return;
    }
    const signal = this._listenerAbort.signal;
    // A planned try of `backgroundWork` (never keeps the process alive), not deferred: the stop
    // must not wait for a listener it is about to close.
    this._cancelRetake = backgroundWork.retryLater(
      'leyyo.pubsub.postgres.PubsubPostgres.retake',
      retryTool.delayOf(RETAKE_RETRY, attempt),
      () => {
        this._cancelRetake = undefined;
        if (signal.aborted || this._database !== database) {
          return;
        }
        return this._takeOnce(signal).then(
          () => {
            if (!signal.aborted && this._client !== undefined) {
              log.info('the postgres listener is back', {
                pubsub: this.name,
                channels: this._channels.size,
              });
            }
          },
          (e: unknown) => {
            if (signal.aborted) {
              return;
            }
            log.warn(
              'the postgres listener could not be taken again',
              e instanceof Error ? e : undefined,
              {
                pubsub: this.name,
              },
            );
            this._retake(attempt + 1);
          },
        );
      },
    );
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
          connection: this.name,
          driver: this.tech,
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
          connection: this.name,
          driver: this.tech,
          hint: 'The connection opens at bootstrap when it has subscribers or is eager, else on its first publish; before that it has no PostgreSQL client.',
          fix: 'Await pubsub.connect() before reading .native, read it after a publish, or open the connection at start with .configure({ eager: true }) (PUBSUB_POSTGRES_EAGER=true).',
        },
      );
    }
    return { database, client };
  }
}
