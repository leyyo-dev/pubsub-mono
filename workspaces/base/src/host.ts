import {
  closing,
  type Connection,
  connections,
  type ConnectionSpec,
  containerOf,
  healthChecks,
  Injectable,
  OnBootstrap,
  OnShutdown,
  tasks,
} from '@leyyo/core';
import type { PubsubBase } from './base.ts';
import { PubsubUnavailableError } from './errors/pubsub-unavailable.error.ts';
import { pubsubs } from './pool.ts';
import { publishers } from './publisher.ts';
import { subscribers } from './subscriber.ts';
import { pubsubRelay } from './relay.ts';

// The pool with the methods the package uses itself.

/**
 * Puts the pub/sub connections into the lifecycle: a connection with a subscriber (or an eager one)
 * opens at bootstrap, any other on its first publish; all close at shutdown.
 * Every connection gets a non-critical health check, `pubsub-<name>`, through `healthChecks` of
 * `@leyyo/core`, and `pubsubMetrics` measures the messages; both reach the endpoints once the
 * application plugs a health and metrics package into the core. Joins the application when the
 * package is imported; never call it yourself.
 */
@Injectable()
export class PubsubHost {
  /** Removes the main thread's side of the relay of isolated workers. */
  private _unserve: (() => void) | undefined;

  /**
   * Attaches the setups left without `.attach()`, reads the config of every attached connection (a
   * wrong config stops the start, opened or not), prepares the subscribers, opens the connections a
   * subscriber uses and the eager ones (`.configure({ eager: true })`, `PUBSUB_<DRIVER>_EAGER`,
   * `PUBSUB_EAGER`), registers their health checks, declares the publishers, then subscribes the
   * subscribers. Any other connection opens on its first publish (its driver loads its library
   * then), and its health check is `UP` until then. A required connection that fails stops the
   * start; an optional one (`.optional()`) is tried again in the background, and its subscribers
   * subscribe once it is back (the restore of its connection, run again with backoff while one of
   * them fails; a developer error drops it; its check is `DOWN` meanwhile). In a task of
   * `leyyo run` the subscribers are not mounted (`tasks.isTask`): the publishers are declared and
   * the task may publish, but nothing takes messages. It also registers the main thread's side of
   * the relay that publishes for isolated workers (`isolated.relay` of `@leyyo/core`); in an
   * isolated worker it does nothing: the worker opens no connection, mounts no subscriber, and its
   * publishes go to the main thread.
   * @throws {DeveloperError} `leyyo.pubsub.eager-request` for `PUBSUB_EAGER=true` on a connection
   * of the request scope, and the checks of the setups, of `subscribers.prepare`
   * (`leyyo.pubsub.request-inbound`) and of `subscribers.mount`.
   */
  @OnBootstrap()
  async connect(): Promise<void> {
    if (pubsubRelay.isActive) {
      // An isolated worker opens no connection and mounts no subscriber: its publishes go to the
      // main thread's connections (common-1463).
      return;
    }
    this._unserve?.();
    this._unserve = pubsubRelay.serve((name) => pubsubs.get(name));
    pubsubs.$leyyo.verify();
    const list = pubsubs.list();
    // Read and checked at start, also for a connection that opens later.
    list.forEach((p) => p.$leyyo.options());
    const specs = list.map((p) => this._specOf(p));
    specs.forEach((s) => connections.register(s));
    // The handlers of the application this host runs in, not every class of the process.
    const container = containerOf(this);
    // The subscribers first: they decide which connections open at start.
    if (!tasks.isTask) {
      subscribers.prepare({ container });
    }
    await Promise.all(specs.map((s) => connections.start(s)));
    this._registerChecks();
    publishers.declare(container);
    if (!tasks.isTask) {
      await subscribers.mount({ container });
    }
  }

  /** Stops the subscribers, then closes every connection; one that fails to close keeps no other open. */
  @OnShutdown()
  async close(): Promise<void> {
    this._unserve?.();
    this._unserve = undefined;
    connections.stop('pubsub');
    await subscribers.stop();
    // One failed close never stops the others, and it is logged, never swallowed.
    await Promise.all(
      pubsubs
        .list()
        .map((c) => closing.quietly(() => c.close(), { area: 'pubsub', connection: c.name })),
    );
  }

  /** How `connections` opens a connection, and when (its direction, whether it is eager). */
  private _specOf(pubsub: PubsubBase): ConnectionSpec {
    return {
      area: 'pubsub',
      name: pubsub.name,
      open: () => pubsub.connect(),
      probe: () => connections.probe(pubsub),
      restore: () => this._restore(pubsub.name),
      unavailable: () => new PubsubUnavailableError({ pubsub: pubsub.name, op: 'down' }),
      direction: pubsub.direction,
      isEager: pubsub.$leyyo.isEager(),
    };
  }

  /** A non-critical health check per connection, once per process. */
  private _registerChecks(): void {
    for (const connection of pubsubs.list()) {
      const name = `pubsub-${connection.name}`;
      if (!healthChecks.has(name)) {
        healthChecks.register({
          name,
          critical: false,
          ...this._connectionOf(connection.name),
          // A connection left for its first publish is UP, with the subscribers held back on it.
          idleDetails: () => this._heldOf(connection.name),
          check: async () => {
            await connection.ping();
            return this._subscribersOf(connection.name);
          },
        });
      }
    }
  }

  /** The subscribers held back on a connection, for its check; `undefined` without any. */
  private _heldOf(connection: string): { held: readonly string[] } | undefined {
    const held = subscribers.held(connection);
    return held.length === 0 ? undefined : { held };
  }

  /**
   * Subscribes the subscribers that waited for a connection that was down (not in a task of
   * `leyyo run`): the restore of its connection, run by the core each time it is back and again
   * with backoff while one of them fails.
   */
  private async _restore(connection: string): Promise<void> {
    if (!tasks.isTask) {
      await subscribers.mountWaiting(connection);
    }
  }

  /**
   * The subscribers of a connection for its check: `DOWN` while one still waits for it
   * (`waiting`: it takes nothing though the connection answers), with the held and waiting ones in
   * the details; nothing (`UP`) without either.
   */
  private _subscribersOf(
    connection: string,
  ): { status: 'UP' | 'DOWN'; details: Record<string, unknown> } | undefined {
    const held = this._heldOf(connection);
    const waiting = subscribers.waiting(connection);
    if (held === undefined && waiting.length === 0) {
      return undefined;
    }
    return {
      status: waiting.length > 0 ? 'DOWN' : 'UP',
      details: { ...held, ...(waiting.length === 0 ? {} : { waiting }) },
    };
  }

  /** The state of a connection for its health check, once it was opened. */
  private _connectionOf(name: string): { connection?: Connection } {
    const connection = connections.find('pubsub', name);
    return connection === undefined ? {} : { connection };
  }
}
