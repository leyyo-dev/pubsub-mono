import { isolated, type MessagingTarget } from '@leyyo/core';
import type { PubsubBase, PublishInput } from './base.ts';

/** The name of the relay of the publishes (`isolated.relay` of `@leyyo/core`). */
const RELAY_NAME = 'leyyo.pubsub.publish';

/** The name of the relay of the health checks (`ping`) of a worker. */
const PING_RELAY_NAME = 'leyyo.pubsub.ping';

/** A publish of an isolated worker, as it crosses to the main thread. */
interface RelayedPublish {
  /** The connection; `main` when left out. */
  readonly pubsub: string | undefined;
  readonly channel: MessagingTarget;
  readonly input: PublishInput;
}

/** A ping of an isolated worker, as it crosses to the main thread. */
interface RelayedPing {
  /** The connection; `main` when left out. */
  readonly pubsub: string | undefined;
}

/**
 * The calls of an isolated worker that need a connection (common-1463, common-1683): a worker
 * opens no pub/sub connection of its own; each publish and each ping goes to the main thread as a
 * message (`isolated.relay` of `@leyyo/core`, `leyyo.pubsub.publish` and `leyyo.pubsub.ping`),
 * which makes it on its open connection of the same name, in the context of the call (its
 * correlation id, trace and propagated fields go into the headers there), and answers its error.
 * @internal
 */
export interface PubsubRelay {
  /** Whether publishes are relayed: this thread is an isolated worker. */
  readonly isActive: boolean;
  /**
   * Sends a publish to the main thread and waits for it. The data crosses as the JSON the
   * connection would send.
   * @throws {BaseError} The error of the publish on the main thread, revived as its class.
   */
  publish(pubsub: string | undefined, channel: MessagingTarget, input: PublishInput): Promise<void>;
  /**
   * Sends a ping to the main thread, which pings its connection of the name, and waits for it.
   * @throws {BaseError} The error of the ping on the main thread, revived as its class
   * (`PubsubUnavailableError`, `leyyo.pubsub.not-found` for a name the main thread lacks).
   */
  ping(pubsub: string | undefined): Promise<void>;
  /**
   * Registers the main thread's side of both relays, calling the connection `find` answers;
   * `PubsubHost` does it at bootstrap and removes it at shutdown with the function answered.
   */
  serve(find: (name: string | undefined) => PubsubBase): () => void;
}

class PubsubRelayImpl implements PubsubRelay {
  private _find: ((name: string | undefined) => PubsubBase) | undefined;

  get isActive(): boolean {
    return isolated.isWorker;
  }

  async publish(
    pubsub: string | undefined,
    channel: MessagingTarget,
    input: PublishInput,
  ): Promise<void> {
    const call: RelayedPublish = {
      pubsub,
      channel,
      input: {
        ...input,
        data: this._json(input.data),
        // Epoch milliseconds cross as they are, whatever the thread boundary does with a `Date`.
        ...(input.deadline instanceof Date ? { deadline: input.deadline.getTime() } : {}),
      },
    };
    await isolated.relay.call(RELAY_NAME, call);
  }

  async ping(pubsub: string | undefined): Promise<void> {
    await isolated.relay.call(PING_RELAY_NAME, { pubsub } satisfies RelayedPing);
  }

  serve(find: (name: string | undefined) => PubsubBase): () => void {
    this._find = find;
    const removePublish = isolated.relay.register(RELAY_NAME, this._handle);
    const removePing = isolated.relay.register(PING_RELAY_NAME, this._handlePing);
    return () => {
      removePublish();
      removePing();
    };
  }

  /** The main thread's side: one function, so a second host registers the same handler. */
  private readonly _handle = (payload: unknown): Promise<void> => {
    // The payload is the worker's own `RelayedPublish`.
    const call = payload as RelayedPublish;
    const pubsub = (this._find as (name: string | undefined) => PubsubBase)(call.pubsub);
    return pubsub.publish(call.channel, call.input);
  };

  /** The main thread's side of a ping: one function, as `_handle`. */
  private readonly _handlePing = (payload: unknown): Promise<void> => {
    // The payload is the worker's own `RelayedPing`.
    const call = payload as RelayedPing;
    return (this._find as (name: string | undefined) => PubsubBase)(call.pubsub).ping();
  };

  /** The data as the JSON the connection writes, parsed again: what crosses is what would be sent. */
  private _json(data: unknown): unknown {
    // JSON has no text for these (the connection would send none either); the rest round-trips.
    if (data === undefined || typeof data === 'function' || typeof data === 'symbol') {
      return undefined;
    }
    return JSON.parse(JSON.stringify(data)) as unknown;
  }
}

/**
 * The relay of the pub/sub publishes.
 * @internal
 */
export const pubsubRelay: PubsubRelay = new PubsubRelayImpl();
