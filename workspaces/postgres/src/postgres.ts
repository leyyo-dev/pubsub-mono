import { container, DeveloperError, logger, Token } from '@leyyo/core';
import {
  PubSub,
  PubSubMessageTooLargeError,
  PubSubSetup,
  type PubSubSetupOptions,
  type WireListener,
  type WireListenOptions,
  type WireMessage,
} from '@leyyo/pubsub';
import { sqls } from '@leyyo/sql';
import { PostgresDatabase } from '@leyyo/sql-postgres';

/** The pg pool of a PostgreSQL database. */
type PgPool = PostgresDatabase['native'];

/** A pg client taken from the pool: the promise form of `Pool.connect`. */
type ListenClient = PgPool['connect'] extends { (): Promise<infer C>; (callback: never): void }
  ? C
  : never;

/** Options a PostgreSQL pub/sub setup collects, by setup method. */
export interface PostgresPubSubSetupOptions extends PubSubSetupOptions {
  readonly database?: string | Token<PostgresDatabase> | PostgresDatabase;
}

/** The setup of `PostgresPubSub`: `.database(...)`, `.pubsub(...)`, `.attach()`. */
export class PostgresPubSubSetup extends PubSubSetup<PostgresPubSub, PostgresPubSubSetupOptions> {
  /**
   * The database of `@leyyo/sql-postgres` it uses, by its name, a DI token or itself (`prv.6.3`);
   * `default` when left out.
   */
  database(database: string | Token<PostgresDatabase> | PostgresDatabase): this {
    return this.set('database', database);
  }
}

/** The envelope on the wire: NOTIFY has no headers. */
interface Envelope {
  readonly h: Record<string, string>;
  readonly v: string;
}

/** The longest channel name PostgreSQL keeps (NAMEDATALEN - 1); longer ones are cut. */
const MAX_CHANNEL_BYTES = 63;
/** A NOTIFY payload is shorter than 8000 bytes. */
const MAX_PAYLOAD_BYTES = 7999;
/** The first wait before a broken listener is taken again; it doubles up to the next one. */
const RETRY_DELAY_MS = 500;
const MAX_RETRY_DELAY_MS = 30_000;

const log = logger.named('leyyo.pubsub.postgres');

/** The envelope of a received payload, or `undefined` when it is not one. */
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
 * A pub/sub connection on PostgreSQL's LISTEN / NOTIFY, over a database of `@leyyo/sql-postgres`:
 * `PostgresPubSub.create().database('main').attach()`, for services that have PostgreSQL and no
 * Redis. It publishes through the database's pool and listens on one client taken from it; when
 * that client breaks, another is taken (waits from 0.5 s doubling up to 30 s) and listens on the
 * same channels again; what was sent meanwhile is lost, as pub/sub allows. Channels are exact (no
 * patterns), at most 63 bytes; a message with its headers stays under 8000 bytes. A notification
 * is delivered when its transaction commits.
 */
export class PostgresPubSub extends PubSub<PgPool> {
  private readonly _database: string | Token<PostgresDatabase> | PostgresDatabase | undefined;
  private _resolved: PostgresDatabase | undefined;
  private _client: ListenClient | undefined;
  private readonly _channels = new Map<string, Set<WireListenOptions>>();
  private _retry: NodeJS.Timeout | undefined;
  private _isClosing = false;

  /** The setup of a PostgreSQL pub/sub connection. */
  static create(name?: string): PostgresPubSubSetup {
    return new PostgresPubSubSetup(name, (o, n) => new PostgresPubSub(n, o));
  }

  protected constructor(name: string | undefined, options: Readonly<PostgresPubSubSetupOptions>) {
    super('postgres', name, options.pubsub);
    this._database = options.database;
  }

  /**
   * The pg pool of the database.
   * @throws {DeveloperError} `leyyo.pubsub.postgres.not-connected` before `connect`.
   */
  get native(): PgPool {
    return this._ready().database.native;
  }

  /** Whether the database is open and a client listens; `false` while a broken one is replaced. */
  get isConnected(): boolean {
    return this._client !== undefined && this._resolved?.isConnected === true;
  }

  /** PostgreSQL has no pattern channels. */
  override readonly hasPatterns: boolean = false;

  /**
   * Opens the database when it is not, then takes a client to listen on.
   * @throws {DeveloperError} `leyyo.sql.not-found` and the other checks of `sqls.get`,
   * `leyyo.pubsub.postgres.not-a-postgres-database` for a token of something else.
   */
  async connect(): Promise<void> {
    if (this._client !== undefined) {
      return;
    }
    const database = this._resolve();
    await database.connect();
    this._isClosing = false;
    this._resolved = database;
    this._client = await this._take(database);
  }

  protected disconnect(): Promise<void> {
    this._isClosing = true;
    clearTimeout(this._retry);
    this._retry = undefined;
    const client = this._client;
    this._client = undefined;
    this._channels.clear();
    // The database belongs to its own host; only the listening client goes back to the pool,
    // destroyed, so its LISTENs end with it.
    if (client !== undefined) {
      this._release(client);
    }
    return Promise.resolve();
  }

  protected async sendPing(): Promise<void> {
    await this._ready().database.native.query('SELECT 1');
  }

  protected async send(channel: string, message: WireMessage): Promise<void> {
    this._checkLength(channel);
    const envelope: Envelope = { h: { ...message.headers }, v: message.value };
    const payload = JSON.stringify(envelope);
    const bytes = Buffer.byteLength(payload);
    if (bytes > MAX_PAYLOAD_BYTES) {
      throw new PubSubMessageTooLargeError({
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

  /** The database given by its name, a DI token or itself. */
  private _resolve(): PostgresDatabase {
    const given = this._database;
    if (given === undefined || typeof given === 'string') {
      return sqls.get(PostgresDatabase, given);
    }
    const value: unknown = given instanceof Token ? container.get(given) : given;
    if (!(value instanceof PostgresDatabase)) {
      throw new DeveloperError(
        'leyyo.pubsub.postgres.not-a-postgres-database',
        'Only a database of @leyyo/sql-postgres can carry the pub/sub',
        { pubsub: this.name, ...(given instanceof Token ? { token: given.toString() } : {}) },
      );
    }
    return value;
  }

  /** Takes a client from the pool that listens on the channels known so far. */
  private async _take(database: PostgresDatabase): Promise<ListenClient> {
    const client: ListenClient = await database.native.connect();
    client.on('notification', (n) => {
      this._deliver(n.channel, n.payload ?? '');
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
    const database = this._resolved;
    if (this._isClosing || database === undefined) {
      return;
    }
    this._retry = setTimeout(() => {
      this._retry = undefined;
      this._take(database).then(
        (client) => {
          if (this._isClosing) {
            this._release(client);
            return;
          }
          this._client = client;
          log.info('the postgres listener is back', {
            pubsub: this.name,
            channels: this._channels.size,
          });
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

  /** Gives a client back to the pool, destroyed; one given back already is left alone. */
  private _release(client: ListenClient): void {
    try {
      client.release(true);
    } catch {
      // Released once already, e.g. after it broke.
    }
  }

  private _deliver(channel: string, payload: string): void {
    const envelope = open(payload);
    if (envelope === undefined) {
      log.warn('a postgres notification is not a leyyo envelope', undefined, { channel });
      return;
    }
    for (const listener of this._channels.get(channel) ?? []) {
      listener.onMessage(channel, { value: envelope.v, headers: envelope.h });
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
        { pubsub: this.name, channel },
      );
    }
  }

  private _ready(): { database: PostgresDatabase; client: ListenClient } {
    const database = this._resolved;
    const client = this._client;
    if (database === undefined || client === undefined) {
      throw new DeveloperError(
        'leyyo.pubsub.postgres.not-connected',
        'The PostgreSQL pub/sub works once it is connected',
        { pubsub: this.name },
      );
    }
    return { database, client };
  }
}
