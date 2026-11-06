import { DeveloperError, stereotypes } from '@leyyo/core';
import type { PubSub } from './pub-sub.ts';

declare module '@leyyo/core' {
  interface StereotypeMap {
    pubsub: true;
  }
}

// The registry is global and tests load the package again, so it is defined once.
if (!stereotypes.has('pubsub')) {
  stereotypes.define('pubsub', {
    description: 'A connection to a pub/sub system; the driver is its sub-kind',
  });
}

/** The pub/sub connections of the process, by name. */
export interface PubSubPool {
  /**
   * The connection of the name (`default` when none is given).
   * @throws {DeveloperError} `leyyo.pubsub.not-found` when there is none.
   */
  get(name?: string): PubSub;
  /** The connection of the name, or `undefined`. */
  find(name?: string): PubSub | undefined;
  /** Every connection, in the order they were attached. */
  list(): PubSub[];
  /** Only for tests: forgets every connection and setup without closing them. */
  $testReset(): void;
}

/** The pool with the methods the package uses itself; not exported from the package. */
export class PubSubPoolImpl implements PubSubPool {
  private readonly _connections = new Map<string, PubSub>();
  private readonly _pending = new Set<object>();

  get(name = 'default'): PubSub {
    const found = this._connections.get(name);
    if (found === undefined) {
      throw new DeveloperError('leyyo.pubsub.not-found', 'No pub/sub connection of this name', {
        name,
      });
    }
    return found;
  }

  find(name = 'default'): PubSub | undefined {
    return this._connections.get(name);
  }

  list(): PubSub[] {
    return [...this._connections.values()];
  }

  $testReset(): void {
    this._connections.clear();
    this._pending.clear();
  }

  /** Remembers a setup until it is attached. */
  track(setup: object): void {
    this._pending.add(setup);
  }

  /**
   * Adds an attached connection.
   * @throws {DeveloperError} `leyyo.pubsub.duplicate-name`.
   */
  add(setup: object, connection: PubSub): void {
    this._pending.delete(setup);
    if (this._connections.has(connection.name)) {
      throw new DeveloperError(
        'leyyo.pubsub.duplicate-name',
        'A pub/sub connection of this name is already attached',
        { name: connection.name },
      );
    }
    this._connections.set(connection.name, connection);
    stereotypes.$leyyo.mark(connection, 'pubsub', { sub: connection.tech });
  }

  /**
   * Stops the start when a setup was created and never attached.
   * @throws {DeveloperError} `leyyo.pubsub.not-attached`.
   */
  verify(): void {
    if (this._pending.size > 0) {
      throw new DeveloperError(
        'leyyo.pubsub.not-attached',
        'A pub/sub setup was created but never attached',
        { count: this._pending.size },
      );
    }
  }
}

/** The pub/sub connections of the process: `pubSubs.get('main')`. */
export const pubSubs: PubSubPool = new PubSubPoolImpl();
