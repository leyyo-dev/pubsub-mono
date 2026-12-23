import {
  DataSourcePoolImpl,
  DeveloperError,
  stereotypes,
  messagingCommandTool,
  messagingHookTool,
  type DataSourcePool,
  type MessagingEndpointInput,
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

/**
 * The pub/sub connections of the process, by name (the pool of `@leyyo/core`). In an isolated
 * worker a name the worker did not attach answers a relaying connection (common-1683) from `get`
 * and `find`: its `publish` and `ping` go to the main thread's connection of the name, nothing
 * opens in the worker, and the main thread answers `leyyo.pubsub.not-found` for a name it lacks.
 * On the main thread `get` throws `leyyo.pubsub.not-found` when there is none. `hook(...)` takes a
 * `PubsubHook` or a transport of `pubsub.opened` and `pubsub.closed`. A read attaches the setups
 * left without `.attach()` first.
 */
export type PubsubPool = DataSourcePool<PubsubBase, PubsubHook>;

/** The pool with the relaying connections of an isolated worker; not exported from the package. */
class PubsubPoolImpl extends DataSourcePoolImpl<PubsubBase, PubsubHook> {
  /** The relaying connections of an isolated worker, by name. */
  private readonly _relayed = new Map<string, PubsubRelayed>();

  constructor() {
    super({
      hooks: pubsubHooks,
      resetKey: 'leyyo.pubsub.pubsubs',
      onAdd: (connection) => {
        stereotypes.$leyyo.mark(connection, 'pubsub', { sub: connection.tech });
      },
      errors: {
        notFound: (name) =>
          new DeveloperError('leyyo.pubsub.not-found', 'No pub/sub connection of this name', {
            name,
            hint: 'pubsubs.get(name) returns only a connection whose setup was created; none has this name.',
            fix: `Set up the connection at startup, e.g. PubsubRedis.named('${name}').configure(...) (PubsubRedis.configure(...) for main), check the name, or use pubsubs.find(name) when it is optional.`,
          }),
        duplicateName: (connection) =>
          new DeveloperError(
            'leyyo.pubsub.duplicate-name',
            'A pub/sub connection of this name is already attached',
            {
              name: connection.name,
              hint: 'Connections are found by their names; two with the same name could not be told apart.',
              fix: `Set up "${connection.name}" once, or give the second setup another name: PubsubRedis.named('other-name').configure(...).`,
            },
          ),
      },
    });
  }

  /** The connection of the name; `get` reads it too. In a worker, a relaying one when none. */
  override find(name = PUBSUB_DEFAULT_NAME): PubsubBase | undefined {
    const found = super.find(name);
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

  /**
   * The endpoints of the attached connections, for a hook attached after they were declared
   * (`messagingHookTool.registerSource`); it attaches no setup left without `.attach()`.
   */
  endpoints(): MessagingEndpointInput[] {
    return this.$leyyo.attached().flatMap((p) => p.$leyyo.endpoints());
  }

  override $testReset(): void {
    this._relayed.clear();
    super.$testReset();
  }
}

const pubsubPool = new PubsubPoolImpl();

/** The pub/sub connections of the process: `pubsubs.get('main')`. */
export const pubsubs: PubsubPool = pubsubPool;

// A hook attached after the subscribers started and the publishers were declared reads them again
// from the connections, which keep them anyway; without a hook nothing is read (leyyo/common-mono
// `docs/hooks.md`, section 7.1).
messagingHookTool.registerSource(pubsubHooks, () => pubsubPool.endpoints());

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
