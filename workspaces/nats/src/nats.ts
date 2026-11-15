import { connections, DeveloperError, logger, systemInfo, type HookSet } from '@leyyo/core';
import {
  PubsubBase,
  type PubsubErrorClass,
  PubsubMessageTooLargeError,
  PubsubSetup,
  PubsubTimeoutError,
  PubsubUnavailableError,
  type PubsubHook,
  type PubsubSettings,
  type WireListener,
  type WireListenOptions,
  type WireMessage,
} from '@leyyo/pubsub';
import {
  connect,
  headers as natsHeaders,
  type NatsConnection,
  type NodeConnectionOptions,
  type Subscription as NatsSubscription,
} from '@nats-io/transport-node';
import { PubsubNatsConfig, type PubsubNatsOptions } from './config/nats.config.ts';

/** The library's own options of `.native(...)`: TLS, credentials files, timeouts, reconnects. */
export type PubsubNatsNative = NodeConnectionOptions;

/**
 * The setup of `PubsubNats`: `.configure(...)`, `.native(...)` with the options of the connection
 * (the servers and the credentials of the options win), `.attach()`.
 */
export class PubsubNatsSetup extends PubsubSetup<
  PubsubNats,
  PubsubNatsOptions,
  PubsubNatsOptions,
  PubsubNatsNative
> {}

const log = logger.named('leyyo.pubsub.nats');

/** A running `listen`: what it listens on and its subscriptions on the current connection. */
interface Listening {
  readonly options: WireListenOptions;
  subscriptions: NatsSubscription[];
}

/** The longest wait between two tries to open the connection again. */
const MAX_BACKOFF_MS = 30_000;

/** The wait after the `failures`-th failure in a row: 1 s, doubled every time, up to 30 s. */
const backoff = (failures: number): number =>
  Math.min(1000 * 2 ** Math.min(failures - 1, 5), MAX_BACKOFF_MS);

/** Waits `ms`, or less when `signal` aborts meanwhile. */
const wait = (ms: number, signal: AbortSignal): Promise<void> =>
  new Promise((resolve) => {
    const done = (): void => {
      clearTimeout(timer);
      signal.removeEventListener('abort', done);
      resolve();
    };
    const timer = setTimeout(done, signal.aborted ? 0 : ms);
    signal.addEventListener('abort', done, { once: true });
  });

/**
 * A pub/sub connection to NATS (core NATS, without JetStream) through the official client:
 * `PubsubNats.create().configure(PUBSUB_NATS_CONFIG).attach()` reads `PUBSUB_NATS_*`,
 * `.configure({ servers: ['localhost:4222'] })` takes the options. Channels are subjects; headers travel as
 * NATS headers.
 *
 * The client reconnects without end (`maxReconnectAttempts: -1`, unless `.native(...)` says
 * otherwise). When the connection closes for good anyway (e.g. its credentials were refused), it
 * is reported down, a new one is opened with a growing wait, and every running subscriber listens
 * on it again; what was published meanwhile is lost (at most once).
 */
export class PubsubNats extends PubsubBase<NatsConnection, PubsubNatsOptions> {
  private readonly _library: PubsubNatsNative;
  private _connection: NatsConnection | undefined;
  /** The open under way, so two callers never build two connections. */
  private _opening: Promise<void> | undefined;
  /** Aborted by `disconnect`: ends the reconnecting. */
  private _closing = new AbortController();
  /** Every running `listen`, subscribed again on a new connection. */
  private readonly _listening = new Set<Listening>();

  /** The setup of a NATS pub/sub connection. */
  static create(name?: string): PubsubNatsSetup {
    return new PubsubNatsSetup(
      name,
      (settings, n, library, hooks) => new PubsubNats(n, settings, library, hooks),
      PubsubNatsConfig,
    );
  }

  protected constructor(
    name: string,
    settings: PubsubSettings<PubsubNatsOptions, PubsubNatsOptions>,
    library: PubsubNatsNative | undefined,
    hooks?: HookSet<PubsubHook>,
  ) {
    super('nats', name, settings, library, hooks);
    this._library = library ?? {};
  }

  /**
   * The connection of the client.
   * @throws {DeveloperError} `leyyo.pubsub.not-open` before `connect`.
   */
  get native(): NatsConnection {
    return this._ready();
  }

  /** Whether the connection is open. */
  get isConnected(): boolean {
    return this._connection !== undefined && !this._connection.isClosed();
  }

  /**
   * Opens the connection. The servers and the credentials of the options win over those of
   * `.native(...)`.
   * @throws {ConfigLoadError} when the config of the connection is missing or wrong;
   * {DeveloperError} `leyyo.pubsub.nats.missing-servers` for an empty list of servers.
   */
  protected open(): Promise<void> {
    if (this.isConnected) {
      return Promise.resolve();
    }
    if (this._closing.signal.aborted) {
      this._closing = new AbortController();
    }
    this._opening ??= this._open().finally(() => {
      this._opening = undefined;
    });
    return this._opening;
  }

  private async _open(): Promise<void> {
    const { servers, user, password, token } = this.resolved();
    if (servers.length === 0) {
      throw new DeveloperError('leyyo.pubsub.nats.missing-servers', 'Give at least one server', {
        pubsub: this.name,
        hint: 'A NATS connection connects to one of its servers; with none it has nowhere to go.',
        fix: "Give at least one server: .configure({ servers: ['localhost:4222'] }), or set PUBSUB_NATS_SERVERS (PUBSUB_NATS_<NAME>_SERVERS for a named connection).",
      });
    }
    const own = { servers, user, pass: password, token };
    for (const key of ['servers', 'user', 'pass', 'token'] as const) {
      if (own[key] !== undefined && this._library[key] !== undefined) {
        log.warn(`${key} of .native(...) is overridden by the options`, { pubsub: this.name });
      }
    }
    const connection = await connect({
      name: systemInfo.serviceName ?? 'leyyo',
      // The library gives up after 10 tries by default; a connection of a service never does.
      maxReconnectAttempts: -1,
      ...this._library,
      servers: [...servers],
      ...(user === undefined ? {} : { user }),
      ...(password === undefined ? {} : { pass: password }),
      ...(token === undefined ? {} : { token }),
    });
    this._connection = connection;
    void connection.closed().then((e) => {
      this._lost(connection, e);
    });
  }

  /**
   * The connection closed for good without `disconnect`: reports it down, opens a new one with a
   * growing wait, and subscribes every running listener on it again.
   */
  private _lost(connection: NatsConnection, cause: unknown): void {
    if (this._connection !== connection) {
      return;
    }
    this._connection = undefined;
    const error =
      cause === undefined
        ? new PubsubUnavailableError({ pubsub: this.name, op: 'connection' })
        : PubsubUnavailableError.from(cause, { pubsub: this.name, op: 'connection' });
    log.error('the connection closed; opening a new one', error, { pubsub: this.name });
    connections.find('pubsub', this.name)?.report(error);
    const signal = this._closing.signal;
    const isClosing = (): boolean => signal.aborted;
    void (async () => {
      for (let failures = 1; !isClosing() && !this.isConnected; failures++) {
        await wait(backoff(failures), signal);
        if (isClosing()) {
          return;
        }
        try {
          await this.open();
          const current = this._ready();
          for (const listening of this._listening) {
            listening.subscriptions = this._subscribe(current, listening.options);
          }
          await current.flush();
          connections.find('pubsub', this.name)?.report();
          log.info('the connection is open again', { pubsub: this.name });
        } catch (e) {
          log.warn('the connection could not open again; trying later', {
            pubsub: this.name,
            cause: e,
          });
        }
      }
    })();
  }

  protected async disconnect(): Promise<void> {
    this._closing.abort();
    await this._opening?.catch(() => undefined);
    const connection = this._connection;
    this._connection = undefined;
    if (connection !== undefined && !connection.isClosed()) {
      await connection.close();
    }
  }

  protected async sendPing(): Promise<void> {
    await this._ready().flush();
  }

  /**
   * A timeout of the client (a flush, a subscribe that waits for the server) is
   * `PubsubTimeoutError`; the rest is `PubsubUnavailableError`. A message over the server's
   * `max_payload` is refused before it is sent (`PubsubMessageTooLargeError`).
   */
  protected override errorClassOf(e: unknown): PubsubErrorClass | undefined {
    return e instanceof Error && e.name === 'TimeoutError' ? PubsubTimeoutError : undefined;
  }

  protected send(channel: string, message: WireMessage): Promise<void> {
    const connection = this._ready();
    const limitBytes = connection.info?.max_payload;
    const bytes = Buffer.byteLength(message.value);
    if (limitBytes !== undefined && bytes > limitBytes) {
      throw new PubsubMessageTooLargeError({ pubsub: this.name, bytes, limitBytes });
    }
    const headers = natsHeaders();
    for (const [key, value] of Object.entries(message.headers)) {
      headers.set(key, value);
    }
    connection.publish(channel, message.value, { headers });
    return Promise.resolve();
  }

  protected async listen(options: WireListenOptions): Promise<WireListener> {
    const connection = this._ready();
    const listening: Listening = { options, subscriptions: this._subscribe(connection, options) };
    this._listening.add(listening);
    // The server knows the subscriptions once the client's buffer is flushed.
    await connection.flush();
    return {
      stop: () => {
        this._listening.delete(listening);
        if (this._connection !== undefined && !this._connection.isClosed()) {
          listening.subscriptions.forEach((s) => {
            s.unsubscribe();
          });
        }
        return Promise.resolve();
      },
    };
  }

  /** Subscribes to the channels and patterns of a listener on a connection. */
  private _subscribe(connection: NatsConnection, options: WireListenOptions): NatsSubscription[] {
    const subscriptions: NatsSubscription[] = [];
    // A NATS `*` is one token, as in the base.
    for (const subject of [...options.channels, ...options.patterns]) {
      subscriptions.push(
        connection.subscribe(subject, {
          callback: (e, msg) => {
            if (e !== null) {
              log.warn('a nats subscription failed', e, { subject });
              return;
            }
            const received: Record<string, string> = {};
            for (const key of msg.headers?.keys() ?? []) {
              received[key.toLowerCase()] = msg.headers?.get(key) ?? '';
            }
            options.onMessage(msg.subject, { value: msg.string(), headers: received });
          },
        }),
      );
    }
    return subscriptions;
  }

  private _ready(): NatsConnection {
    if (this._connection === undefined) {
      throw new DeveloperError(
        'leyyo.pubsub.not-open',
        'The NATS connection exists once it is opened',
        {
          pubsub: this.name,
          hint: 'The connection opens at bootstrap; before that it has no NATS client.',
          fix: 'Use the connection after the application has started (in a handler or an @OnReady method), not while modules load or in a constructor; check isConnected when unsure.',
        },
      );
    }
    return this._connection;
  }
}
