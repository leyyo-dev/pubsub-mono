import { config, DeveloperError, logger, systemInfo } from '@leyyo/core';
import {
  PubSub,
  PubSubMessageTooLargeError,
  PubSubSetup,
  type PubSubSetupOptions,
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
import { NatsPubSubConfig } from './config/nats-pub-sub.config.ts';

/** Options a NATS setup collects, by setup method. */
export interface NatsPubSubSetupOptions extends PubSubSetupOptions {
  readonly nats?: NodeConnectionOptions;
}

/** The setup of `NatsPubSub`: `.nats(...)`, `.pubsub(...)`, `.attach()`. */
export class NatsPubSubSetup extends PubSubSetup<NatsPubSub, NatsPubSubSetupOptions> {
  /** The options of the client's `connect` (servers, user, tls, reconnects), passed through. */
  nats(options: NodeConnectionOptions): this {
    return this.set('nats', options);
  }
}

const log = logger.named('leyyo.pubsub.nats');

/**
 * A pub/sub connection to NATS (core NATS, without JetStream) through the official client:
 * `NatsPubSub.create('main').nats({ servers: ['localhost:4222'] }).attach()`. Without servers in
 * code it reads `PUBSUB_NATS_SERVERS` when it connects. Channels are subjects; headers travel as
 * NATS headers.
 */
export class NatsPubSub extends PubSub<NatsConnection> {
  private readonly _options: NodeConnectionOptions;
  private _connection: NatsConnection | undefined;

  /** The setup of a NATS pub/sub connection. */
  static create(name?: string): NatsPubSubSetup {
    return new NatsPubSubSetup(name, (o, n) => new NatsPubSub(n, o));
  }

  protected constructor(name: string | undefined, options: Readonly<NatsPubSubSetupOptions>) {
    super('nats', name, options.pubsub);
    this._options = options.nats ?? {};
  }

  /**
   * The connection of the client.
   * @throws {DeveloperError} `leyyo.pubsub.nats.not-connected` before `connect`.
   */
  get native(): NatsConnection {
    return this._ready();
  }

  /** Whether the connection is open. */
  get isConnected(): boolean {
    return this._connection !== undefined && !this._connection.isClosed();
  }

  /**
   * Opens the connection.
   * @throws {DeveloperError} `leyyo.pubsub.nats.missing-servers` when neither the code nor
   * `PUBSUB_NATS_SERVERS` gives servers.
   */
  async connect(): Promise<void> {
    if (this.isConnected) {
      return;
    }
    const servers = this._options.servers ?? config.get(NatsPubSubConfig).servers;
    if (servers === undefined || servers.length === 0) {
      throw new DeveloperError(
        'leyyo.pubsub.nats.missing-servers',
        'Give the NATS servers in .nats({ servers }) or PUBSUB_NATS_SERVERS',
        { pubsub: this.name },
      );
    }
    this._connection = await connect({
      name: systemInfo.serviceName ?? 'leyyo',
      ...this._options,
      servers,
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
      throw new PubSubMessageTooLargeError({ pubsub: this.name, bytes, limitBytes });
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
        'leyyo.pubsub.nats.not-connected',
        'The NATS connection exists once it is opened',
        { pubsub: this.name },
      );
    }
    return this._connection;
  }
}
