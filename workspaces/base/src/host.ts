import {
  closing,
  type Connection,
  connections,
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

// The pool with the methods the package uses itself.

/**
 * Puts the pub/sub connections into the lifecycle: they open at bootstrap and close at shutdown.
 * Every connection gets a non-critical health check, `pubsub-<name>`, through `healthChecks` of
 * `@leyyo/core`, and `pubsubMetrics` measures the messages; both reach the endpoints once the
 * application plugs a health and metrics package into the core. Joins the application when the
 * package is imported; never call it yourself.
 */
@Injectable()
export class PubsubHost {
  /**
   * Attaches the setups left without `.attach()`, opens every attached connection, registers their
   * health checks, declares the publishers, then subscribes the subscribers. A required connection
   * that fails stops the start; an optional one (`.optional()`) is tried again in the background,
   * and its subscribers subscribe once it is back. In a task of `leyyo run` the subscribers are
   * not mounted (`tasks.isTask`): the connections open and the publishers are declared, so the
   * task may publish, but nothing takes messages.
   * @throws {DeveloperError} the checks of the setups and of `subscribers.mount`.
   */
  @OnBootstrap()
  async connect(): Promise<void> {
    pubsubs.$leyyo.verify();
    await Promise.all(
      pubsubs.list().map((p) =>
        connections.open({
          area: 'pubsub',
          name: p.name,
          open: () => p.connect(),
          probe: () => this._probe(p),
          unavailable: () => new PubsubUnavailableError({ pubsub: p.name, op: 'down' }),
        }),
      ),
    );
    this._registerChecks();
    // The handlers of the application this host runs in, not every class of the process.
    const container = containerOf(this);
    publishers.declare(container);
    if (!tasks.isTask) {
      await subscribers.mount({ container });
    }
  }

  /** Stops the subscribers, then closes every connection; one that fails to close keeps no other open. */
  @OnShutdown()
  async close(): Promise<void> {
    connections.stop('pubsub');
    await subscribers.stop();
    // One failed close never stops the others, and it is logged, never swallowed.
    await Promise.all(
      pubsubs
        .list()
        .map((c) => closing.quietly(() => c.close(), { area: 'pubsub', connection: c.name })),
    );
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
          check: () => connection.ping(),
        });
      }
    }
  }

  /**
   * Tells whether a connection known to be down is back; once it is, the subscribers that waited
   * for it subscribe (not in a task of `leyyo run`).
   */
  private async _probe(pubsub: PubsubBase): Promise<void> {
    await connections.probe(pubsub);
    // Up before the subscribers subscribe, or their calls would fail at once again.
    connections.find('pubsub', pubsub.name)?.report();
    if (!tasks.isTask) {
      await subscribers.mountWaiting(pubsub.name);
    }
  }

  /** The state of a connection for its health check, once it was opened. */
  private _connectionOf(name: string): { connection?: Connection } {
    const connection = connections.find('pubsub', name);
    return connection === undefined ? {} : { connection };
  }
}
