import { Injectable, OnBootstrap, OnShutdown, packageGuard } from '@leyyo/core';
import { pubSubMetrics } from './metrics.ts';
import { pubSubs, type PubSubPoolImpl } from './pool.ts';
import { subscribers } from './subscriber.ts';

// The pool with the methods the package uses itself.
const pubSubPool = pubSubs as PubSubPoolImpl;

// Names of the health checks registered so far; a check is registered once per process.
const checked = new Set<string>();

/**
 * Puts the pub/sub connections into the lifecycle: they open at bootstrap and close at shutdown.
 * When the application has imported `@leyyo/app-infra`, every connection gets a non-critical
 * health check, `pubsub-<name>`, and `pubSubMetrics` measures the messages. Joins the application when the package is imported; never call it yourself.
 */
@Injectable()
export class PubSubHost {
  /**
   * Opens every attached connection, registers their health checks, then subscribes the
   * subscribers.
   * @throws {DeveloperError} `leyyo.pubsub.not-attached` when a setup was never attached, and the
   * checks of `subscribers.mount`.
   */
  @OnBootstrap()
  async connect(): Promise<void> {
    pubSubPool.verify();
    await Promise.all(pubSubPool.list().map((c) => c.connect()));
    await this._attachInfra();
    await subscribers.mount();
  }

  /** Stops the subscribers, then closes every connection; one that fails to close keeps no other open. */
  @OnShutdown()
  async close(): Promise<void> {
    await subscribers.stop();
    await Promise.allSettled(pubSubPool.list().map((c) => c.close()));
  }

  /**
   * A check per connection and the metrics of `pubSubMetrics`, when the application has imported
   * `@leyyo/app-infra`; it is never loaded from here, so an application without it gets no infra endpoints.
   */
  private async _attachInfra(): Promise<void> {
    if (!packageGuard.has('@leyyo/app-infra')) {
      return;
    }
    const infra = await import('@leyyo/app-infra');
    pubSubMetrics.attach(infra.metrics);
    for (const connection of pubSubPool.list()) {
      const name = `pubsub-${connection.name}`;
      if (!checked.has(name)) {
        infra.health.register({ name, critical: false, check: () => connection.ping() });
        checked.add(name);
      }
    }
  }
}
