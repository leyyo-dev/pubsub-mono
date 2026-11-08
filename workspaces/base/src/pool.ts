import {
  DeveloperError,
  stereotypes,
  type HookTransport,
  type HookAddOptions,
  testResets,
} from '@leyyo/core';
import { PUBSUB_DEFAULT_NAME, type PubsubBase } from './base.ts';
import { pubsubHooks, type PubsubHook } from './hooks.ts';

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
export interface PubsubPool {
  /**
   * The connection of the name (`main` when none is given).
   * @throws {DeveloperError} `leyyo.pubsub.not-found` when there is none.
   */
  get(name?: string): PubsubBase;
  /** The connection of the name, or `undefined`. */
  find(name?: string): PubsubBase | undefined;
  /** Every connection, in the order they were attached. */
  list(): PubsubBase[];
  /**
   * Attaches a hook that is told when a connection opens and closes (`docs/hooks.md` of
   * leyyo/common-mono): a `PubsubHook`, or a transport that sends its events on `pubsub.opened` and
   * `pubsub.closed`. It takes the events of every connection without hooks of its own (`.hook(...)`
   * of its setup); with `options.override` also of those, whose own hooks are skipped then.
   * `options.digestKey` digests the secrets of the options; without it they are left out. Only the
   * application attaches.
   * @throws {DeveloperError} `leyyo.core.pool.attach-in-construction`,
   * `leyyo.core.pool.attach-from-package`.
   */
  hook(hookOrTransport: PubsubHook | HookTransport, options?: HookAddOptions): void;
  /** Only for tests: forgets every connection, setup and hook without closing them. */
  $testReset(): void;
}

/** The pool with the methods the package uses itself; not exported from the package. */
export class PubsubPoolImpl implements PubsubPool {
  private readonly _connections = new Map<string, PubsubBase>();
  private readonly _pending = new Set<object>();

  get(name = PUBSUB_DEFAULT_NAME): PubsubBase {
    const found = this._connections.get(name);
    if (found === undefined) {
      throw new DeveloperError('leyyo.pubsub.not-found', 'No pub/sub connection of this name', {
        name,
      });
    }
    return found;
  }

  find(name = PUBSUB_DEFAULT_NAME): PubsubBase | undefined {
    return this._connections.get(name);
  }

  list(): PubsubBase[] {
    return [...this._connections.values()];
  }

  hook(hookOrTransport: PubsubHook | HookTransport, options?: HookAddOptions): void {
    pubsubHooks.add(hookOrTransport, options);
  }

  $testReset(): void {
    this._connections.clear();
    this._pending.clear();
    pubsubHooks.$testReset();
  }

  /** Remembers a setup until it is attached. */
  track(setup: object): void {
    this._pending.add(setup);
  }

  /** Forgets a setup that was built outside the pool (`PubsubSetup.$leyyo.build()`). */
  untrack(setup: object): void {
    this._pending.delete(setup);
  }

  /**
   * Adds an attached connection.
   * @throws {DeveloperError} `leyyo.pubsub.duplicate-name`.
   */
  add(setup: object, connection: PubsubBase): void {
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

/** The pub/sub connections of the process: `pubsubs.get('main')`. */
export const pubsubs: PubsubPool = new PubsubPoolImpl();

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.pubsub.pubsubs', () => {
  pubsubs.$testReset();
});
