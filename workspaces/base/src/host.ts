import {
  connections,
  Injectable,
  type Connection,
  OnBootstrap,
  OnShutdown,
  packageGuard,
  tasks,
} from '@leyyo/core';
import type { PubsubBase } from './base.ts';
import { PubsubUnavailableError } from './errors/pubsub-unavailable.error.ts';
import { pubsubMetrics } from './metrics.ts';
import { pubsubs, type PubsubPoolImpl } from './pool.ts';
import { publishers } from './publisher.ts';
import { subscribers } from './subscriber.ts';

// The pool with the methods the package uses itself.
const pubsubPool = pubsubs as PubsubPoolImpl;

// Names of the health checks registered so far; a check is registered once per process.
const checked = new Set<string>();

/**
 * Puts the pub/sub connections into the lifecycle: they open at bootstrap and close at shutdown.
 * When the application has imported `@leyyo/app-infra`, every connection gets a non-critical
 * health check, `pubsub-<name>`, and `pubsubMetrics` measures the messages. Joins the application when the package is imported; never call it yourself.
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
    pubsubPool.verify();
    await Promise.all(
      pubsubPool.list().map((p) =>
        connections.open({
          area: 'pubsub',
          name: p.name,
          open: () => p.connect(),
          probe: () => this._probe(p),
          unavailable: () => new PubsubUnavailableError({ pubsub: p.name, op: 'down' }),
        }),
      ),
    );
    await this._attachInfra();
    publishers.declare();
    if (!tasks.isTask) {
      await subscribers.mount();
    }
  }

  /** Stops the subscribers, then closes every connection; one that fails to close keeps no other open. */
  @OnShutdown()
  async close(): Promise<void> {
    connections.stop('pubsub');
    await subscribers.stop();
    await Promise.allSettled(pubsubPool.list().map((c) => c.close()));
  }

  /**
   * A check per connection and the metrics of `pubsubMetrics`, when the application has imported
   * `@leyyo/app-infra`; it is never loaded from here, so an application without it gets no infra endpoints.
   */
  private async _attachInfra(): Promise<void> {
    if (!packageGuard.has('@leyyo/app-infra')) {
      return;
    }
    const infra = await import('@leyyo/app-infra');
    pubsubMetrics.attach(infra.metrics);
    for (const connection of pubsubPool.list()) {
      const name = `pubsub-${connection.name}`;
      if (!checked.has(name)) {
        infra.health.register({
          name,
          critical: false,
          ...this._connectionOf(connection.name),
          check: () => connection.ping(),
        });
        checked.add(name);
      }
    }
  }

  /**
   * Tells whether a connection known to be down is back; once it is, the subscribers that waited
   * for it subscribe (not in a task of `leyyo run`).
   */
  private async _probe(pubsub: PubsubBase): Promise<void> {
    await (pubsub.isConnected ? pubsub.ping() : pubsub.connect());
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
