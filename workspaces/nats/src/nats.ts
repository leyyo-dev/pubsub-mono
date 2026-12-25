import {
  closing,
  connections,
  DeveloperError,
  logger,
  systemInfo,
  transportPolicy,
  type HookSet,
  type TransportTls,
} from '@leyyo/core';
import {
  PubsubAuthenticationError,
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
import type * as NatsTransport from '@nats-io/transport-node';
import type {
  NatsConnection,
  NodeConnectionOptions,
  Subscription as NatsSubscription,
} from '@nats-io/transport-node';
import { retryTool } from '@leyyo/util-retry';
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

const log = logger.named('leyyo.pubsub.PubsubNats');

/** A running `listen`: what it listens on and its subscriptions on the current connection. */
interface Listening {
  readonly options: WireListenOptions;
  subscriptions: NatsSubscription[];
  /** The connection its subscriptions are on. */
  connection: NatsConnection;
}

/**
 * The waits between two tries to open the connection again (`retryTool` of `@leyyo/util-retry`):
 * 1 s, doubled every time up to 30 s, spread by ±20 % so the pods that lost the server together do
 * not come back together.
 */
const RECONNECT_RETRY = { times: 0, delayMs: 1000, maxDelayMs: 30_000, jitter: 0.2 } as const;

/**
 * How often the client pings the server, and how many pings may stay unanswered before it drops
 * the connection and reconnects: a half-open connection is found in about 40 s instead of the
 * library's 4 to 6 minutes (2 minutes x 2), while publishes on it time out. `.native(...)` wins.
 */
const PING_INTERVAL_MS = 20_000;
const MAX_PING_OUT = 2;

/** The names of the client's errors for refused credentials or a subject the user may not use. */
const AUTH_NAMES = new Set([
  'AuthorizationError',
  'PermissionViolationError',
  'UserAuthenticationExpiredError',
]);

/**
 * A pub/sub connection to NATS (core NATS, without JetStream) through the official client:
 * `PubsubNats.create().configure(PUBSUB_NATS_CONFIG).attach()` reads `PUBSUB_NATS_*`,
 * `.configure({ servers: ['localhost:4222'] })` takes the options. Channels are subjects; headers travel as
 * NATS headers.
 *
 * The client reconnects without end (`maxReconnectAttempts: -1`) and pings the server every 20 s,
 * dropping a connection after 2 unanswered pings (`pingInterval`, `maxPingOut`), unless
 * `.native(...)` says otherwise. When the connection closes for good anyway (e.g. its credentials
 * were refused), it is reported down, a new one is opened with a growing wait, and every running
 * subscriber listens on it again; what was published meanwhile is lost (at most once).
 */
export class PubsubNats extends PubsubBase<NatsConnection, PubsubNatsOptions> {
  private readonly _library: PubsubNatsNative;
  private _connection: NatsConnection | undefined;
  /** The connection whose server is gone while the client reconnects by itself. */
  private _offline: NatsConnection | undefined;

  /** The replacement socket until its subscriptions have been flushed. */
  private _restoring: NatsConnection | undefined;
  /** The NATS library, loaded on the first open: a connection that never opens never loads it. */
  private _transport: typeof NatsTransport | undefined;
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
    // Options given in code are checked at attach; a config section when it is read.
    if ('options' in settings) {
      this._checkTransport(settings.options);
    }
  }

  /**
   * The options of the config, checked by the transport policy when they are read.
   * @throws {DeveloperError} `leyyo.core.transport.refused`, `leyyo.core.transport.no-reason`.
   */
  protected override toOptions(values: PubsubNatsOptions): PubsubNatsOptions {
    this._checkTransport(values);
    return values;
  }

  /**
   * The connection of the client.
   * @throws {DeveloperError} `leyyo.pubsub.not-open` before `connect`.
   */
  get native(): NatsConnection {
    return this._ready();
  }

  /** Whether the connection is open and its server there; `false` while the client reconnects. */
  get isConnected(): boolean {
    const connection = this._connection;
    return connection !== undefined && !connection.isClosed() && this._offline !== connection;
  }

  /**
   * Opens the connection. The servers and the credentials of the options win over those of
   * `.native(...)`.
   * @throws {ConfigLoadError} when the config of the connection is missing or wrong;
   * {DeveloperError} `leyyo.pubsub.nats.missing-servers` for an empty list of servers.
   */
  protected open(signal?: AbortSignal): Promise<void> {
    if (this.isConnected) {
      return Promise.resolve();
    }
    if (this._opening !== undefined) {
      return this._opening;
    }
    if (this._connection !== undefined && !this._connection.isClosed()) {
      // The client reconnects by itself, with its subscriptions; a second one would double them.
      return Promise.reject(this._gone('connect'));
    }
    if (this._closing.signal.aborted) {
      this._closing = new AbortController();
    }
    const lifetime = this._closing.signal;
    const openingSignal = signal === undefined ? lifetime : AbortSignal.any([signal, lifetime]);
    this._opening = this._open(openingSignal).finally(() => {
      this._opening = undefined;
    });
    return this._opening;
  }

  private async _open(signal: AbortSignal): Promise<void> {
    signal.throwIfAborted();
    const { servers, user, password, token } = this.resolved();
    if (servers.length === 0) {
      throw new DeveloperError('leyyo.pubsub.nats.missing-servers', 'Give at least one server', {
        connection: this.name,
        driver: this.tech,
        hint: 'A NATS connection connects to one of its servers; with none it has nowhere to go.',
        fix: "Give at least one server: .configure({ servers: ['localhost:4222'] }), or set PUBSUB_NATS_SERVERS (PUBSUB_NATS_<NAME>_SERVERS for a named connection).",
      });
    }
    const own = { servers, user, pass: password, token };
    for (const key of ['servers', 'user', 'pass', 'token'] as const) {
      if (own[key] !== undefined && this._library[key] !== undefined) {
        log.warn('an option of .native(...) is overridden by the options', {
          option: key,
          pubsub: this.name,
        });
      }
    }
    // Loaded on the first open: an application whose connection never opens never loads it.
    this._transport ??= await import('@nats-io/transport-node');
    signal.throwIfAborted();
    const connection = await this._transport.connect(this._connectOptions());
    if (signal.aborted) {
      await closing.quietly(() => connection.close(), { area: 'pubsub', connection: this.name });
      signal.throwIfAborted();
    }
    this._connection = connection;
    void this._follow(connection);
    void connection.closed().then((e) => {
      this._lost(connection, e);
    });
  }

  /**
   * Follows the state of the connection: while its server is gone the client drops what is
   * published, without an error, so the connection counts as down until it is back.
   */
  private async _follow(connection: NatsConnection): Promise<void> {
    for await (const { type } of connection.status()) {
      if (this._connection !== connection) {
        return;
      }
      if (type === 'disconnect' && this._offline !== connection) {
        this._offline = connection;
        const error = this._gone('connection');
        log.warn('the server is gone; the client reconnects', error, { pubsub: this.name });
        connections.find('pubsub', this.name)?.report(error);
      } else if (type === 'reconnect' && this._offline === connection) {
        this._offline = undefined;
        log.info('the server is back', { pubsub: this.name });
        connections.find('pubsub', this.name)?.report();
      }
    }
  }

  private _gone(op: string): PubsubUnavailableError {
    return new PubsubUnavailableError({
      connection: this.name,
      driver: this.tech,
      op,
      reason: 'disconnected',
    });
  }

  /**
   * The options of the connection: the defaults of the connection (reconnects without end, pings
   * every `PING_INTERVAL_MS`), then `.native(...)`, then the servers and the credentials of the
   * config.
   */
  private _connectOptions(): PubsubNatsNative {
    const { servers, user, password, token } = this.resolved();
    return {
      name: systemInfo.serviceName ?? 'leyyo',
      // The library gives up after 10 tries by default; a connection of a service never does.
      maxReconnectAttempts: -1,
      pingInterval: PING_INTERVAL_MS,
      maxPingOut: MAX_PING_OUT,
      ...this._library,
      ...this._tlsOf(servers),
      servers: [...servers],
      ...(user === undefined ? {} : { user }),
      ...(password === undefined ? {} : { pass: password }),
      ...(token === undefined ? {} : { token }),
    };
  }

  /**
   * The `tls` of the connection: the one of `.native(...)`, else `{}` (TLS required, the
   * certificate verified) when a server is `tls://`. nats.js drops the scheme of a server, so
   * without it a `tls://` server would get TLS only when the server offers it.
   */
  private _tlsOf(servers: readonly string[]): Pick<PubsubNatsNative, 'tls'> {
    const own = this._library.tls;
    if (own !== undefined) {
      return { tls: own };
    }
    return servers.some((s) => /^tls:\/\//i.test(s.trim())) ? { tls: {} } : {};
  }

  /**
   * Reports every server to the transport policy of `@leyyo/core` (common-1660): off loopback the
   * connection goes with TLS and the certificate verified (a `tls://` server or the `tls` of
   * `.native(...)`; the user, password or token travel in the CONNECT of the protocol), unless it
   * has an exception (`insecure`). Without a `tls` the client upgrades only when the server offers
   * it, so that is reported as `opportunistic`; `tls: null` is plain text.
   * @throws {DeveloperError} `leyyo.core.transport.refused`, `leyyo.core.transport.no-reason`.
   */
  private _checkTransport(options: PubsubNatsOptions): void {
    const { tls: given } = this._tlsOf(options.servers);
    const tls: TransportTls =
      given === undefined
        ? 'opportunistic'
        : given === null
          ? 'none'
          : (given as { readonly rejectUnauthorized?: unknown }).rejectUnauthorized === false
            ? 'unverified'
            : 'verified';
    const native = this._library;
    const hasCredentials =
      options.user !== undefined ||
      options.password !== undefined ||
      options.token !== undefined ||
      native.user !== undefined ||
      native.pass !== undefined ||
      native.token !== undefined ||
      native.authenticator !== undefined;
    for (const server of options.servers) {
      transportPolicy.check({
        kind: 'nats',
        name: this.name,
        address: server,
        tls,
        hasCredentials,
        insecure: options.insecure,
        setting:
          'PUBSUB_NATS_SERVERS (tls://; a private CA: .native({ tls: { ca } })), or PUBSUB_NATS_INSECURE_REASON',
      });
    }
  }

  /**
   * The connection closed for good without `disconnect`: reports it down, opens a new one with a
   * growing wait, and subscribes every running listener on it again. The loop ends only once the
   * listeners are subscribed (or at `disconnect`), not when the connection is open: another path
   * (the probe of the core) may open it meanwhile, without the listeners; the loop then subscribes
   * them on that connection without waiting.
   */
  private _lost(connection: NatsConnection, cause: unknown): void {
    if (this._connection !== connection) {
      return;
    }
    this._connection = undefined;
    const error =
      cause === undefined
        ? new PubsubUnavailableError({ connection: this.name, driver: this.tech, op: 'connection' })
        : PubsubUnavailableError.from(cause, {
            connection: this.name,
            driver: this.tech,
            op: 'connection',
          });
    log.error('the connection closed; opening a new one', error, { pubsub: this.name });
    connections.find('pubsub', this.name)?.report(error);
    const signal = this._closing.signal;
    const isClosing = (): boolean => signal.aborted;
    void (async () => {
      for (let failures = 1; !isClosing(); failures++) {
        if (!this.isConnected) {
          await retryTool.wait(retryTool.delayOf(RECONNECT_RETRY, failures), signal);
          if (isClosing()) {
            return;
          }
        }
        let current: NatsConnection | undefined;
        try {
          await this.open(signal);
          if (isClosing()) {
            return;
          }
          current = this._ready();
          this._restoring = current;
          for (const listening of this._listening) {
            listening.subscriptions = this._subscribe(current, listening.options);
            listening.connection = current;
          }
          await current.flush();
          if (isClosing() || this._connection !== current) {
            return;
          }
          this._restoring = undefined;
          connections.find('pubsub', this.name)?.report();
          log.info('the connection is open again', { pubsub: this.name });
          return;
        } catch (e) {
          if (current !== undefined && this._connection === current) {
            // A socket with incomplete subscriptions is not a successful reconnect.
            this._connection = undefined;
            const failed = current;
            await closing.quietly(() => failed.close(), { area: 'pubsub', connection: this.name });
          }
          if (isClosing()) {
            return;
          }
          log.warn('the connection could not open again; trying later', e, {
            pubsub: this.name,
          });
        } finally {
          if (this._restoring === current) {
            this._restoring = undefined;
          }
        }
      }
    })();
  }

  protected async disconnect(): Promise<void> {
    this._closing.abort();
    const connection = this._connection;
    this._connection = undefined;
    this._restoring = undefined;
    this._listening.clear();
    if (connection !== undefined && !connection.isClosed()) {
      await connection.close();
    }
  }

  protected async sendPing(): Promise<void> {
    const current = this._ready();
    if (this._offline === current) {
      throw this._gone('ping');
    }
    if (this._restoring === current) {
      throw new PubsubUnavailableError({ connection: this.name, driver: this.tech, op: 'restore' });
    }
    await current.flush();
    if (this._connection !== current) {
      throw new PubsubUnavailableError({ connection: this.name, driver: this.tech, op: 'ping' });
    }
  }

  /**
   * A timeout of the client (a flush, a subscribe that waits for the server) is
   * `PubsubTimeoutError`; refused credentials or a subject the user may not use
   * (`AuthorizationError`, `PermissionViolationError`, `UserAuthenticationExpiredError`)
   * `PubsubAuthenticationError`; the rest is `PubsubUnavailableError`. A message over the server's
   * `max_payload` is refused before it is sent (`PubsubMessageTooLargeError`).
   */
  protected override errorClassOf(e: unknown): PubsubErrorClass | undefined {
    if (!(e instanceof Error)) {
      return undefined;
    }
    return e.name === 'TimeoutError'
      ? PubsubTimeoutError
      : AUTH_NAMES.has(e.name)
        ? PubsubAuthenticationError
        : undefined;
  }

  protected send(channel: string, message: WireMessage): Promise<void> {
    const { connection, transport } = this._loaded();
    if (this._offline === connection) {
      return Promise.reject(this._gone('publish'));
    }
    const limitBytes = connection.info?.max_payload;
    const bytes = Buffer.byteLength(message.value);
    if (limitBytes !== undefined && bytes > limitBytes) {
      throw new PubsubMessageTooLargeError({
        connection: this.name,
        driver: this.tech,
        bytes,
        limitBytes,
      });
    }
    const headers = transport.headers();
    for (const [key, value] of Object.entries(message.headers)) {
      headers.set(key, value);
    }
    connection.publish(channel, message.value, { headers });
    return Promise.resolve();
  }

  protected async listen(options: WireListenOptions): Promise<WireListener> {
    const lifetime = this._closing.signal;
    const signal =
      options.signal === undefined ? lifetime : AbortSignal.any([options.signal, lifetime]);
    signal.throwIfAborted();
    const connection = this._ready();
    const listening: Listening = {
      options,
      subscriptions: this._subscribe(connection, options),
      connection,
    };
    this._listening.add(listening);
    // The server knows the subscriptions once the client's buffer is flushed.
    const cancelled = Promise.withResolvers<never>();
    const onAbort = (): void => {
      cancelled.reject(signal.reason);
    };
    signal.addEventListener('abort', onAbort, { once: true });
    try {
      signal.throwIfAborted();
      await Promise.race([connection.flush(), cancelled.promise]);
      signal.throwIfAborted();
    } catch (e) {
      // The caller gets no listener to stop: its subscriptions must not keep running the handler,
      // nor be subscribed again after a reconnect.
      this._listening.delete(listening);
      this._unsubscribe(listening);
      throw e;
    } finally {
      signal.removeEventListener('abort', onAbort);
    }
    return {
      stop: () => {
        this._listening.delete(listening);
        this._unsubscribe(listening);
        return Promise.resolve();
      },
      // The client keeps the subscriptions across its own reconnects; a connection closed for
      // good loses them until `_lost` subscribes them on the next one and flushes it.
      isRunning: () => {
        const current = this._connection;
        return (
          current !== undefined &&
          listening.connection === current &&
          this._restoring !== current &&
          this._offline !== current &&
          !current.isClosed()
        );
      },
    };
  }

  /** Leaves the subscriptions of a listener while the connection is open. */
  private _unsubscribe(listening: Listening): void {
    if (this._connection !== undefined && !this._connection.isClosed()) {
      listening.subscriptions.forEach((s) => {
        s.unsubscribe();
      });
    }
  }

  /** Subscribes to the channels and patterns of a listener on a connection. */
  private _subscribe(connection: NatsConnection, options: WireListenOptions): NatsSubscription[] {
    const subscriptions: NatsSubscription[] = [];
    // A NATS `*` is one token, as in the base.
    try {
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
    } catch (error) {
      // The caller has no stop handle if registration fails partway through.
      subscriptions.forEach((subscription) => {
        subscription.unsubscribe();
      });
      throw error;
    }
    return subscriptions;
  }

  private _ready(): NatsConnection {
    if (this._connection === undefined) {
      throw this._notOpen();
    }
    return this._connection;
  }

  /** The connection and the library it was opened with, both there once it opened. */
  private _loaded(): { connection: NatsConnection; transport: typeof NatsTransport } {
    const connection = this._ready();
    if (this._transport === undefined) {
      throw this._notOpen();
    }
    return { connection, transport: this._transport };
  }

  /** `leyyo.pubsub.not-open`: the connection or its library is used before the first open. */
  private _notOpen(): DeveloperError {
    return new DeveloperError(
      'leyyo.pubsub.not-open',
      'The NATS connection exists once it is opened',
      {
        connection: this.name,
        driver: this.tech,
        hint: 'The connection opens at bootstrap when it has subscribers or is eager, else on its first publish; before that it has no NATS client.',
        fix: 'Await pubsub.connect() before reading .native, read it after a publish, or open the connection at start with .configure({ eager: true }) (PUBSUB_NATS_EAGER=true).',
      },
    );
  }
}
