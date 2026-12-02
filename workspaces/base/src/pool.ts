import {
  DeveloperError,
  stereotypes,
  type HookTransport,
  type HookAddOptions,
  testResets,
  messagingCommandTool,
} from '@leyyo/core';
import { PUBSUB_DEFAULT_NAME, type PubsubBase } from './base.ts';
import { pubsubHooks, type PubsubHook } from './hooks.ts';
import { PubsubRelayed } from './relayed.ts';
import { pubsubRelay } from './relay.ts';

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
   * The connection of the name (`main` when none is given). In an isolated worker a name the worker
   * did not attach answers a relaying connection (common-1683): its `publish` and `ping` go to the
   * main thread's connection of the name, nothing opens in the worker, and the main thread answers
   * `leyyo.pubsub.not-found` for a name it lacks.
   * @throws {DeveloperError} `leyyo.pubsub.not-found` when there is none (on the main thread).
   */
  get(name?: string): PubsubBase;
  /**
   * The connection of the name, or `undefined`. In an isolated worker it answers the relaying
   * connection of `get` too: the worker cannot know which connections the main thread has.
   */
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
  /**
   * Members only leyyo packages use.
   * @internal
   */
  readonly $leyyo: PubsubPoolLeyyo;
}

/**
 * The members of `PubsubPool` only leyyo packages use: its `$leyyo` view.
 * @internal
 */
interface PubsubPoolLeyyo {
  /** Remembers a setup until it is attached. */
  track(setup: object): void;

  /** Forgets a setup that was built outside the pool (`PubsubSetup.$leyyo.build()`). */
  untrack(setup: object): void;

  /**
   * Adds an attached connection.
   * @throws {DeveloperError} `leyyo.pubsub.duplicate-name`.
   */
  add(setup: object, connection: PubsubBase): void;

  /**
   * Attaches every setup left without `.attach()`, in the order they were created; the host calls
   * it before it opens the connections.
   */
  verify(): void;
}

/** The pool with the methods the package uses itself; not exported from the package. */
class PubsubPoolImpl implements PubsubPool {
  private _view: PubsubPoolLeyyo | undefined;

  /**
   * Members only leyyo packages use.
   * @internal
   */
  get $leyyo(): PubsubPoolLeyyo {
    this._view ??= {
      track: (setup) => {
        this._track(setup);
      },
      untrack: (setup) => {
        this._untrack(setup);
      },
      add: (setup, connection) => {
        this._add(setup, connection);
      },
      verify: () => {
        this._verify();
      },
    };
    return this._view;
  }

  private readonly _connections = new Map<string, PubsubBase>();
  private readonly _pending = new Set<object>();
  /** The relaying connections of an isolated worker, by name. */
  private readonly _relayed = new Map<string, PubsubRelayed>();

  get(name = PUBSUB_DEFAULT_NAME): PubsubBase {
    const found = this.find(name);
    if (found === undefined) {
      throw new DeveloperError('leyyo.pubsub.not-found', 'No pub/sub connection of this name', {
        name,
        hint: 'pubsubs.get(name) returns only a connection whose setup was created; none has this name.',
        fix: `Set up the connection at startup, e.g. PubsubRedis.named('${name}').configure(...) (PubsubRedis.configure(...) for main), check the name, or use pubsubs.find(name) when it is optional.`,
      });
    }
    return found;
  }

  find(name = PUBSUB_DEFAULT_NAME): PubsubBase | undefined {
    const found = this._connections.get(name);
    if (found !== undefined || !pubsubRelay.isActive) {
      return found;
    }
    // An isolated worker opens no connection: the one of the main thread publishes (common-1683).
    let relayed = this._relayed.get(name);
    if (relayed === undefined) {
      relayed = new PubsubRelayed(name);
      this._relayed.set(name, relayed);
    }
    return relayed;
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
    this._relayed.clear();
    pubsubHooks.$testReset();
  }

  /** Remembers a setup until it is attached. */
  private _track(setup: object): void {
    this._pending.add(setup);
  }

  /** Forgets a setup that was built outside the pool (`PubsubSetup.$leyyo.build()`). */
  private _untrack(setup: object): void {
    this._pending.delete(setup);
  }

  /**
   * Adds an attached connection.
   * @throws {DeveloperError} `leyyo.pubsub.duplicate-name`.
   */
  private _add(setup: object, connection: PubsubBase): void {
    this._pending.delete(setup);
    if (this._connections.has(connection.name)) {
      throw new DeveloperError(
        'leyyo.pubsub.duplicate-name',
        'A pub/sub connection of this name is already attached',
        {
          name: connection.name,
          hint: 'Connections are found by their names; two with the same name could not be told apart.',
          fix: `Set up "${connection.name}" once, or give the second setup another name: PubsubRedis.named('other-name').configure(...).`,
        },
      );
    }
    this._connections.set(connection.name, connection);
    stereotypes.$leyyo.mark(connection, 'pubsub', { sub: connection.tech });
  }

  /**
   * Attaches every setup left without `.attach()`, in the order they were created; the host calls
   * it before it opens the connections.
   */
  private _verify(): void {
    for (const setup of [...this._pending]) {
      (setup as { attach(): unknown }).attach();
    }
  }
}

/** The pub/sub connections of the process: `pubsubs.get('main')`. */
export const pubsubs: PubsubPool = new PubsubPoolImpl();

// The subscribers of every connection take the pause and resume of the hub, when
// HUB_MESSAGING_COMMANDS (of `@leyyo/app-hub`) names `pubsub` (leyyo/common-mono `docs/hooks.md`, section 7.4).
messagingCommandTool.register('pubsub', {
  pause: async (command) => {
    await Promise.all(pubsubs.list().map((p) => p.$leyyo.pauseReaders(command)));
  },
  resume: async (command) => {
    await Promise.all(pubsubs.list().map((p) => p.$leyyo.resumeReaders(command)));
  },
});

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.pubsub.pubsubs', () => {
  pubsubs.$testReset();
});
