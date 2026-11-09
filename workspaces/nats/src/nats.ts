import { DeveloperError, logger, systemInfo, type HookSet } from '@leyyo/core';
import {
  PubsubBase,
  PubsubMessageTooLargeError,
  PubsubSetup,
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

/**
 * A pub/sub connection to NATS (core NATS, without JetStream) through the official client:
 * `PubsubNats.create().configure(PUBSUB_NATS_CONFIG).attach()` reads `PUBSUB_NATS_*`,
 * `.configure({ servers: ['localhost:4222'] })` takes the options. Channels are subjects; headers travel as
 * NATS headers.
 */
export class PubsubNats extends PubsubBase<NatsConnection, PubsubNatsOptions> {
  private readonly _library: PubsubNatsNative;
  private _connection: NatsConnection | undefined;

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
  protected async open(): Promise<void> {
    if (this.isConnected) {
      return;
    }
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
    this._connection = await connect({
      name: systemInfo.serviceName ?? 'leyyo',
      ...this._library,
      servers: [...servers],
      ...(user === undefined ? {} : { user }),
      ...(password === undefined ? {} : { pass: password }),
      ...(token === undefined ? {} : { token }),
    });
  }

  protected async disconnect(): Promise<void> {
    const connection = this._connection;
    this._connection = undefined;
    if (connection !== undefined && !connection.isClosed()) {
      await connection.close();
    }
  }

  protected async sendPing(): Promise<void> {
    await this._ready().flush();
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
    // The server knows the subscriptions once the client's buffer is flushed.
    await connection.flush();
    return {
      stop: () => {
        if (!connection.isClosed()) {
          subscriptions.forEach((s) => {
            s.unsubscribe();
          });
        }
        return Promise.resolve();
      },
    };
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
