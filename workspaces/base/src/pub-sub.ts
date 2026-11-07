import {
  asl,
  BaseError,
  correlation,
  DeveloperError,
  logger,
  messaging,
  propagation,
} from '@leyyo/core';
import { PubSubUnavailableError } from './errors/pub-sub-unavailable.error.ts';
import { pubSubMetrics, type ReceiveResult } from './metrics.ts';

/** Leyyo options of a pub/sub connection (`.pubsub(...)`), the same for every driver. */
export interface PubSubOptions {
  /**
   * A first segment written before every channel on the wire (`prod` → `prod.orders.order-created`),
   * so several environments or applications can share one server. Kebab-case; none by default.
   */
  readonly prefix?: string;
}

/** A message to publish. */
export interface PublishInput<D = unknown> {
  /** The payload; sent as JSON. */
  readonly data: D;
  /** The version of the payload's shape; 1 by default. Channels never carry a version. */
  readonly dataVersion?: number;
  /** Own headers; the names of `RESERVED_HEADERS` are written by the connection. */
  readonly headers?: Readonly<Record<string, string>>;
}

/** A received message. */
export interface PubSubMessage<D = unknown> {
  /** The channel it was published to, without the prefix of the connection. */
  readonly channel: string;
  readonly data: D;
  readonly dataVersion: number;
  readonly headers: Readonly<Record<string, string>>;
}

/** A subscriber: the channels and what it does with each message. */
export interface SubscribeOptions<D = unknown> {
  /**
   * Channels, or patterns where `*` stands for one segment (`orders.*`). A channel matched by two
   * entries of one subscription comes twice.
   */
  readonly channels: string | readonly string[];
  /**
   * Runs for each message in a context of its own, with the message's correlation id. Messages of
   * one subscription are handled one after the other, in the order they came; a failure is logged
   * and the message is dropped.
   */
  readonly handler: (message: PubSubMessage<D>) => Promise<void>;
}

/** A running subscriber. */
export interface Subscription {
  /** The channels and patterns, as given. */
  readonly channels: readonly string[];
  /** Stops receiving, then waits for the messages already received. */
  stop(): Promise<void>;
}

/** A message as the driver sends and receives it. */
export interface WireMessage {
  readonly value: string;
  readonly headers: Readonly<Record<string, string>>;
  /** The id the system gives a received message, if any; `messaging.messageId`. */
  readonly messageId?: string;
  /**
   * Writes the call fields only the driver has into the context of a received message; the base
   * runs it in that context, after `messaging`.
   */
  readonly writeCallFields?: () => void;
}

/** What the driver needs to start listening. */
export interface WireListenOptions {
  /** Exact channels, with the prefix. */
  readonly channels: readonly string[];
  /** Patterns, with the prefix; `*` stands for one segment. */
  readonly patterns: readonly string[];
  /** Takes a received message with the channel it was published to. */
  readonly onMessage: (channel: string, message: WireMessage) => void;
}

/** A listener of the driver. */
export interface WireListener {
  stop(): Promise<void>;
}

/** Headers the connection writes itself. */
export const RESERVED_HEADERS: readonly string[] = Object.freeze([
  correlation.eventHeader,
  'data-version',
  'content-type',
]);

const NAME = /^[a-z][a-z0-9]*(-[a-z0-9]+)*$/;
const SEGMENT = '[a-z0-9]+(-[a-z0-9]+)*';
const CHANNEL = new RegExp(`^${SEGMENT}(\\.${SEGMENT})+$`);
const PATTERN = new RegExp(`^(${SEGMENT}|\\*)(\\.(${SEGMENT}|\\*))+$`);

const log = logger.named('leyyo.pubsub');

interface Running {
  /** Set once the driver listens; messages may come before. */
  listener: WireListener | undefined;
  chain: Promise<void>;
}

/**
 * A named connection to a pub/sub system: every subscriber receives every message published while
 * it listens, at most once, and nothing is kept for later. Drivers extend it and implement the
 * protected methods; the base checks channels, writes the headers and runs every message in a
 * context of its own. For work that must not be lost, use a broker.
 */
export abstract class PubSub<N = unknown> {
  /** The name of the connection, unique among the pub/sub connections of the process. */
  readonly name: string;
  /** The driver, e.g. `redis`. */
  readonly tech: string;
  private readonly _wirePrefix: string;
  private readonly _running = new Set<Running>();

  /**
   * Takes the driver, the name and the Leyyo options.
   * @throws {DeveloperError} `leyyo.pubsub.invalid-name`, `leyyo.pubsub.invalid-prefix`.
   */
  protected constructor(tech: string, name: string | undefined, options: PubSubOptions = {}) {
    const given = name ?? 'default';
    if (!NAME.test(given)) {
      throw new DeveloperError('leyyo.pubsub.invalid-name', 'A pub/sub name is kebab-case', {
        name: given,
      });
    }
    if (options.prefix !== undefined && !NAME.test(options.prefix)) {
      throw new DeveloperError('leyyo.pubsub.invalid-prefix', 'A channel prefix is kebab-case', {
        prefix: options.prefix,
      });
    }
    this.tech = tech;
    this.name = given;
    this._wirePrefix = options.prefix === undefined ? '' : `${options.prefix}.`;
  }

  /** The client of the driver's library, for what Leyyo does not offer. */
  abstract get native(): N;

  /** Whether the connection is open. */
  abstract get isConnected(): boolean;

  /**
   * Whether subscribers may give patterns (`orders.*`); a driver whose system has none says
   * `false`, and a pattern is refused when it subscribes.
   */
  readonly hasPatterns: boolean = true;

  /** Opens the connection; the lifecycle calls it at bootstrap. */
  abstract connect(): Promise<void>;

  /** Stops the subscribers, waits for their messages, then closes the connection. */
  async close(): Promise<void> {
    const running = [...this._running];
    this._running.clear();
    await Promise.allSettled(running.map((r) => this._stop(r)));
    await this.disconnect();
  }

  /**
   * Asks the server for an answer; the health check of the connection.
   * @throws {PubSubUnavailableError} When it does not answer.
   */
  async ping(): Promise<void> {
    await this._run('ping', () => this.sendPing());
  }

  /** Waits until every subscriber handled the messages it received so far. */
  async drain(): Promise<void> {
    await Promise.all([...this._running].map((r) => r.chain));
  }

  /**
   * Publishes one message to whoever listens on the channel now.
   * @throws {DeveloperError} `leyyo.pubsub.invalid-channel`, `leyyo.pubsub.reserved-header`.
   * @throws {PubSubMessageTooLargeError} When the message is over the limit of the system.
   * @throws {PubSubUnavailableError} When the server does not take it.
   */
  async publish<D>(channel: string, input: PublishInput<D>): Promise<void> {
    this._checkChannel(channel, false);
    const message = this._wire(input);
    await this._run('publish', () => this.send(this._wirePrefix + channel, message));
    pubSubMetrics.published(this.name, channel);
  }

  /**
   * Starts a subscriber of channels and patterns.
   * @throws {DeveloperError} `leyyo.pubsub.invalid-channel`, `leyyo.pubsub.no-channels`,
   * `leyyo.pubsub.no-patterns` for a pattern on a driver without them.
   * @throws {PubSubUnavailableError} When the server does not take it.
   */
  async subscribe<D>(options: SubscribeOptions<D>): Promise<Subscription> {
    const given = typeof options.channels === 'string' ? [options.channels] : [...options.channels];
    if (given.length === 0) {
      throw new DeveloperError('leyyo.pubsub.no-channels', 'A subscriber takes at least a channel');
    }
    given.forEach((c) => {
      this._checkChannel(c, true);
    });
    if (!this.hasPatterns && given.some((c) => c.includes('*'))) {
      throw new DeveloperError(
        'leyyo.pubsub.no-patterns',
        `The ${this.tech} driver takes exact channels only`,
        { pubsub: this.name, channels: given },
      );
    }
    const exact = given.filter((c) => !c.includes('*'));
    const patterns = given.filter((c) => c.includes('*'));
    const matchers = patterns.map(
      (p) => new RegExp(`^${p.replaceAll('.', '\\.').replaceAll('*', SEGMENT)}$`),
    );
    const isMatch = (channel: string): boolean =>
      exact.includes(channel) || matchers.some((m) => m.test(channel));
    const running: Running = { listener: undefined, chain: Promise.resolve() };
    running.listener = await this._run('subscribe', () =>
      this.listen({
        channels: exact.map((c) => this._wirePrefix + c),
        patterns: patterns.map((p) => this._wirePrefix + p),
        onMessage: (wireChannel, wire) => {
          if (!wireChannel.startsWith(this._wirePrefix)) {
            return;
          }
          const channel = wireChannel.slice(this._wirePrefix.length);
          if (!isMatch(channel)) {
            return;
          }
          running.chain = running.chain.then(() => this._handle(channel, wire, options.handler));
        },
      }),
    );
    this._running.add(running);
    return {
      channels: given,
      stop: async () => {
        if (this._running.delete(running)) {
          await this._stop(running);
        }
      },
    };
  }

  /** Asks the server for an answer. */
  protected abstract sendPing(): Promise<void>;
  /** Sends a message to a channel; a message over the system's limit is a `PubSubMessageTooLargeError`. */
  protected abstract send(channel: string, message: WireMessage): Promise<void>;
  /** Starts listening on channels and patterns. */
  protected abstract listen(options: WireListenOptions): Promise<WireListener>;
  /** Closes the connection; listeners are stopped already. */
  protected abstract disconnect(): Promise<void>;

  private async _stop(running: Running): Promise<void> {
    try {
      await running.listener?.stop();
    } finally {
      await running.chain;
    }
  }

  private _wire<D>(input: PublishInput<D>): WireMessage {
    const own = input.headers ?? {};
    for (const name of Object.keys(own)) {
      if (RESERVED_HEADERS.includes(name.toLowerCase())) {
        throw new DeveloperError(
          'leyyo.pubsub.reserved-header',
          'The connection writes this header',
          { header: name },
        );
      }
    }
    const headers: Record<string, string> = {
      ...own,
      'content-type': 'application/json',
      'data-version': String(input.dataVersion ?? 1),
    };
    correlation.toEvent(headers);
    propagation.toHeaders(headers);
    return { value: JSON.stringify(input.data), headers };
  }

  /** Runs the handler in an `event` context; a failure is logged and the message dropped. */
  private async _handle<D>(
    channel: string,
    wire: WireMessage,
    handler: (message: PubSubMessage<D>) => Promise<void>,
  ): Promise<void> {
    let message: PubSubMessage<D>;
    try {
      message = {
        channel,
        data: JSON.parse(wire.value) as D,
        dataVersion: Number(wire.headers['data-version'] ?? 1),
        headers: wire.headers,
      };
    } catch (e) {
      log.error('a pub/sub message is not JSON', e, { channel });
      pubSubMetrics.received(this.name, channel, 'invalid');
      return;
    }
    const startedAt = performance.now();
    let result: ReceiveResult = 'ok';
    const correlationId = correlation.fromEvent(wire.headers);
    try {
      await asl.run(
        'event',
        () => {
          messaging.setAll({
            system: this.tech,
            destination: channel,
            // At most once: every message has one attempt.
            attempt: 1,
            ...(wire.messageId === undefined ? {} : { messageId: wire.messageId }),
          });
          propagation.fromHeaders(wire.headers);
          wire.writeCallFields?.();
          return handler(message);
        },
        correlationId === undefined ? {} : { correlationId },
      );
    } catch (e) {
      result = 'failed';
      log.error('a pub/sub message could not be handled', e, { channel });
    }
    pubSubMetrics.received(this.name, channel, result, (performance.now() - startedAt) / 1000);
  }

  private _checkChannel(channel: string, isPatternAllowed: boolean): void {
    if (!(isPatternAllowed ? PATTERN : CHANNEL).test(channel)) {
      throw new DeveloperError(
        'leyyo.pubsub.invalid-channel',
        isPatternAllowed
          ? 'A channel is <domain>.<event-name> in kebab-case; * stands for one segment'
          : 'A channel is <domain>.<event-name> in kebab-case, without *',
        { channel },
      );
    }
  }

  private async _run<T>(op: string, call: () => Promise<T>): Promise<T> {
    if (!this.isConnected) {
      throw new PubSubUnavailableError({ pubsub: this.name, op });
    }
    try {
      return await call();
    } catch (e) {
      if (e instanceof BaseError) {
        throw e;
      }
      throw PubSubUnavailableError.from(e, { pubsub: this.name, op });
    }
  }
}
