import { DeveloperError, logger } from '@leyyo/core';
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
  readonly database?: string | PostgresDatabase;
}

/** The setup of `PostgresPubSub`: `.database(...)`, `.pubsub(...)`, `.attach()`. */
export class PostgresPubSubSetup extends PubSubSetup<PostgresPubSub, PostgresPubSubSetupOptions> {
  /** The database of `@leyyo/sql-postgres` it uses, by its name or itself; `default` when left out. */
  database(database: string | PostgresDatabase): this {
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
 * Redis. It publishes through the database's pool and listens on one client taken from it for its
 * whole life. Channels are exact (no patterns), at most 63 bytes; a message with its headers stays
 * under 8000 bytes. A notification is delivered when its transaction commits.
 */
export class PostgresPubSub extends PubSub<PgPool> {
  private readonly _database: string | PostgresDatabase | undefined;
  private _resolved: PostgresDatabase | undefined;
  private _client: ListenClient | undefined;
  private readonly _channels = new Map<string, Set<WireListenOptions>>();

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

  /** Whether the database is open and a client listens. */
  get isConnected(): boolean {
    return this._client !== undefined && this._resolved?.isConnected === true;
  }

  /** PostgreSQL has no pattern channels. */
  override readonly hasPatterns: boolean = false;

  /**
   * Opens the database when it is not, then takes a client to listen on.
   * @throws {DeveloperError} `leyyo.sql.not-found` and the other checks of `sqls.get`.
   */
  async connect(): Promise<void> {
    if (this._client !== undefined) {
      return;
    }
    const database =
      this._database instanceof PostgresDatabase
        ? this._database
        : sqls.get(PostgresDatabase, this._database);
    await database.connect();
    const client: ListenClient = await database.native.connect();
    client.on('error', (e) => {
      log.warn('the postgres listener failed', e, { pubsub: this.name });
    });
    client.on('notification', (n) => {
      this._deliver(n.channel, n.payload ?? '');
    });
    this._resolved = database;
    this._client = client;
  }

  protected disconnect(): Promise<void> {
    const client = this._client;
    this._client = undefined;
    this._channels.clear();
    // The database belongs to its own host; only the listening client goes back to the pool,
    // destroyed, so its LISTENs end with it.
    client?.release(true);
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
