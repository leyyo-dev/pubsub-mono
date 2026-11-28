import { isolated, type MessagingTarget } from '@leyyo/core';
import type { PubsubBase, PublishInput } from './base.ts';

/** The name of the pub/sub relay (`isolated.relay` of `@leyyo/core`). */
const RELAY_NAME = 'leyyo.pubsub.publish';

/** A publish of an isolated worker, as it crosses to the main thread. */
interface RelayedPublish {
  /** The connection; `main` when left out. */
  readonly pubsub: string | undefined;
  readonly channel: MessagingTarget;
  readonly input: PublishInput;
}

/**
 * The publishes of an isolated worker (common-1463): a worker opens no pub/sub connection of its
 * own; each publish goes to the main thread as a message (`isolated.relay` of `@leyyo/core`),
 * which publishes it on its open connection of the same name, in the context of the call (its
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
   * Registers the main thread's side, publishing on the connection `find` answers; `PubsubHost`
   * does it at bootstrap and removes it at shutdown with the function answered.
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
      input: { ...input, data: this._json(input.data) },
    };
    await isolated.relay.call(RELAY_NAME, call);
  }

  serve(find: (name: string | undefined) => PubsubBase): () => void {
    this._find = find;
    return isolated.relay.register(RELAY_NAME, this._handle);
  }

  /** The main thread's side: one function, so a second host registers the same handler. */
  private readonly _handle = (payload: unknown): Promise<void> => {
    // The payload is the worker's own `RelayedPublish`.
    const call = payload as RelayedPublish;
    const pubsub = (this._find as (name: string | undefined) => PubsubBase)(call.pubsub);
    return pubsub.publish(call.channel, call.input);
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
