import {
  closing,
  type Connection,
  connections,
  type ConnectionSpec,
  containerOf,
  healthChecks,
  type HookCall,
  Injectable,
  logger,
  OnBootstrap,
  OnReady,
  OnServe,
  OnShutdown,
  OnVerify,
  tasks,
  timeLimits,
} from '@leyyo/core';
import { pubsubAttachWatch } from './attach-watch.ts';
import type { PubsubBase } from './base.ts';
import { PubsubUnavailableError } from './errors/pubsub-unavailable.error.ts';
import { pubsubs } from './pool.ts';
import { publishers } from './publisher.ts';
import { subscribers } from './subscriber.ts';
import { pubsubRelay } from './relay.ts';

const log = logger.named('leyyo.pubsub.PubsubHost');
const DEFAULT_SHUTDOWN_MS = 10_000;

/**
 * Puts the pub/sub connections into the lifecycle: a connection with a subscriber (or an eager one)
 * opens at bootstrap, any other on its first publish; all close at shutdown.
 * Every connection gets a non-critical health check, `pubsub-<name>`, through `healthChecks` of
 * `@leyyo/core`: the server answers its ping and every subscriber of the pod takes messages (a
 * down one makes the check `DOWN`, so the service `DEGRADED`), with the subscribers in its
 * details, and `pubsubMetrics` measures the messages; both reach the endpoints once the
 * application plugs a health and metrics package into the core.
 * A connection attached after `bootstrap` ran (inside a bootstrap hook that runs after it, or
 * while the application runs) joins the same way as it is attached, with the subscribers and
 * publishers that name it.
 * Joins the application when the package is imported; never call it yourself.
 */
@Injectable()
export class PubsubHost {
  /** Removes the main thread's side of the relay of isolated workers. */
  private _unserve: (() => void) | undefined;
  /** The starts of the connections attached after `bootstrap`, not waited for yet. */
  private _late: Promise<unknown>[] = [];
  /** Whether the start still waits for the late ones (`connectLate` at `verify` has not run). */
  private _isStarting = true;

  /** Starts the host explicitly outside the application lifecycle. */
  async connect(): Promise<void> {
    await this.bootstrap();
    await this.connectLate();
    await this.activate();
  }

  /**
   * Attaches the setups left without `.attach()`, reads the config of every attached connection (a
   * wrong config stops the start, opened or not), prepares the subscribers, opens the connections a
   * subscriber uses and the eager ones (`.configure({ eager: true })`, `PUBSUB_<DRIVER>_EAGER`,
   * `PUBSUB_EAGER`), registers their health checks and declares the publishers. The serve hook subscribes after
   * startup checks. Any other connection opens on its first publish (its driver loads its library
   * then), and its health check is `UP` until then. A required connection that fails stops the
   * start; an optional one (`.optional()`) is tried again in the background, and its subscribers
   * subscribe once it is back (the restore of its connection, run again with backoff while one of
   * them fails; a developer error drops it; its check is `DOWN` meanwhile). In a task of
   * `leyyo run` the subscribers are not mounted (`tasks.isTask`): the publishers are declared and
   * the task may publish, but nothing takes messages. It also registers the main thread's side of
   * the relay that publishes for isolated workers (`isolated.relay` of `@leyyo/core`); in an
   * isolated worker it does nothing: the worker opens no connection, mounts no subscriber, and its
   * publishes go to the main thread.
   * A subscriber or a publisher of a connection that is not attached yet waits for it until
   * `connectLate` at `verify`, which refuses the ones still left (`leyyo.pubsub.not-found`).
   * @throws {DeveloperError} `leyyo.pubsub.eager-request` for `PUBSUB_EAGER=true` on a connection
   * of the request scope, and the checks of the setups, of `subscribers.prepare`
   * (`leyyo.pubsub.request-inbound`).
   */
  @OnBootstrap()
  async bootstrap(): Promise<void> {
    if (pubsubRelay.isActive) {
      // An isolated worker opens no connection and mounts no subscriber: its publishes go to the
      // main thread's connections (common-1463).
      return;
    }
    this._unserve?.();
    this._unserve = pubsubRelay.serve((name) => pubsubs.get(name));
    pubsubs.$leyyo.verify();
    const list = pubsubs.list();
    // From here on a connection joins as it is attached (record-39).
    this._late = [];
    this._isStarting = true;
    pubsubAttachWatch.watch((p) => {
      this._startLate(p);
    });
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
    await connections.startAll(specs);
    this._registerChecks();
    // Connection by connection: the publishers of one not attached yet are declared as it is
    // attached.
    list.forEach((p) => {
      publishers.declare(container, p.name);
    });
  }

  /**
   * Waits for the connections attached after `bootstrap` (inside a bootstrap or a ready hook): the
   * config of each was read as it was attached, its subscribers prepared and its publishers
   * declared, and it opened then when it has a subscriber or is eager. A wrong config, a required
   * connection that cannot open or a declaration that is refused stops the start here, as in
   * `bootstrap`. Runs at `ready` and again at `verify`, after every ready hook; at `verify` a
   * subscriber or a publisher whose connection is still not attached stops the start, as it did at
   * bootstrap. A connection attached later still joins (its failure logged as an error).
   * @throws {ConfigLoadError}, the errors of a connection's open, the checks of
   * `subscribers.prepare` and `publishers.declare`, and {DeveloperError} `leyyo.pubsub.not-found`.
   */
  @OnReady()
  @OnVerify()
  async connectLate(call?: HookCall): Promise<void> {
    if (pubsubRelay.isActive) {
      return;
    }
    try {
      while (this._late.length > 0) {
        const batch = this._late;
        this._late = [];
        const failed = (await Promise.allSettled(batch)).find((r) => r.status === 'rejected');
        if (failed !== undefined) {
          throw failed.reason;
        }
      }
      if (call?.stage !== 'ready') {
        this._assertAttached();
      }
    } finally {
      if (call?.stage !== 'ready') {
        this._isStarting = false;
      }
    }
  }

  /**
   * Brings a connection attached after `bootstrap` into the lifecycle: known to `connections` at
   * once, so its first publish opens it; the rest (`_joinLate`) in the background, waited for by
   * `connectLate` during the start and logged as an error after it.
   */
  private _startLate(pubsub: PubsubBase): void {
    const spec = this._specOf(pubsub, false);
    connections.register(spec);
    this._registerChecks([pubsub]);
    // After the code that attached it, as the rest of a setup written right after `.attach()`.
    const starting = Promise.resolve().then(() => this._joinLate(pubsub));
    if (this._isStarting) {
      // `connectLate` reads the error; this copy keeps one nobody waits for from being unhandled.
      starting.catch(() => undefined);
      this._late.push(starting);
      return;
    }
    starting.catch((e: unknown) => {
      log.error('A pub/sub connection attached after the start failed', e, {
        connection: pubsub.name,
        driver: pubsub.tech,
      });
    });
  }

  /**
   * What `bootstrap` does for a connection attached in time, for one attached late, in its order:
   * the config read, its subscribers prepared (they decide whether it opens), the connection
   * started and its publishers declared. The serve hook subscribes its subscribers with the
   * others; one attached after the start has none (`connectLate` refused the subscribers and
   * publishers of a connection still missing at `verify`).
   */
  private async _joinLate(pubsub: PubsubBase): Promise<void> {
    pubsub.$leyyo.options();
    if (!tasks.isTask) {
      subscribers.prepareLate(pubsub.name);
    }
    await connections.start(this._specOf(pubsub));
    publishers.declare(containerOf(this), pubsub.name);
  }

  /**
   * Refuses a subscriber or a publisher whose connection was not attached by the end of the start.
   * @throws {DeveloperError} `leyyo.pubsub.not-found`.
   */
  private _assertAttached(): void {
    const named = [
      ...(tasks.isTask ? [] : subscribers.unattached()),
      ...publishers.pubsubs(containerOf(this)),
    ];
    for (const name of named) {
      pubsubs.get(name);
    }
  }

  /** Starts delivery after startup verification. Subscription failures still fail startup. */
  @OnServe()
  async activate(
    call?: HookCall & { readonly activationOutcome?: Promise<boolean> },
  ): Promise<void> {
    if (!pubsubRelay.isActive && !tasks.isTask) {
      const outcome = call?.activationOutcome;
      await subscribers.mount({
        container: containerOf(this),
        ...(outcome === undefined ? {} : { activationOutcome: outcome }),
      });
    }
  }

  /** Stops the subscribers, then closes every connection; one that fails to close keeps no other open. */
  @OnShutdown()
  async close(call?: HookCall): Promise<void> {
    this._unserve?.();
    this._unserve = undefined;
    pubsubAttachWatch.unwatch();
    this._late = [];
    connections.stop('pubsub');
    const phaseMs = Math.floor((call?.timeoutMs ?? DEFAULT_SHUTDOWN_MS) / 3);
    const stopping = closing.quietly(() => subscribers.stop(), {
      area: 'pubsub',
      phase: 'subscribers',
    });
    if (await timeLimits.outlasts(stopping, phaseMs)) {
      log.warn('pubsub subscribers did not stop in time', { timeoutMs: phaseMs });
    }
    await Promise.all(
      // A close builds nothing: a setup left without .attach() was never started.
      pubsubs.$leyyo.attached().map(async (connection) => {
        const fields = { area: 'pubsub', connection: connection.name };
        const disconnecting = closing.quietly(() => connection.close(phaseMs), fields);
        if (await timeLimits.outlasts(disconnecting, phaseMs)) {
          log.warn('a pubsub connection did not close in time', { ...fields, timeoutMs: phaseMs });
        }
      }),
    );
  }

  /** How `connections` opens a connection, and when (its direction, whether it is eager). */
  private _specOf(pubsub: PubsubBase, isEager = pubsub.$leyyo.isEager()): ConnectionSpec {
    return {
      area: 'pubsub',
      name: pubsub.name,
      open: () => pubsub.connect(),
      probe: () => connections.probe(pubsub),
      restore: () => this._restore(pubsub.name),
      unavailable: () =>
        new PubsubUnavailableError({ connection: pubsub.name, driver: pubsub.tech, op: 'down' }),
      direction: pubsub.direction,
      isEager,
    };
  }

  /** A non-critical health check per connection, once per process. */
  private _registerChecks(list: readonly PubsubBase[] = pubsubs.list()): void {
    for (const connection of list) {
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
            return this._subscribersOf(connection);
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
   * The subscribers of a connection for its check: `DOWN` when one is down (it should take
   * messages and does not) or one still waits for the connection (`waiting`: it takes nothing
   * though the connection answers), with every subscriber, the held ones (waiting for
   * `subscribers.start`, never down) and the waiting ones in the details; nothing (`UP`) when the
   * pod has none of them.
   */
  private _subscribersOf(
    pubsub: PubsubBase,
  ): { status: 'UP' | 'DOWN'; details: Record<string, unknown> } | undefined {
    const running = pubsub.subscribers();
    const held = this._heldOf(pubsub.name);
    const waiting = subscribers.waiting(pubsub.name);
    if (running.length === 0 && held === undefined && waiting.length === 0) {
      return undefined;
    }
    return {
      status: running.some((r) => r.status === 'down') || waiting.length > 0 ? 'DOWN' : 'UP',
      details: {
        ...(running.length === 0 ? {} : { subscribers: running }),
        ...held,
        ...(waiting.length === 0 ? {} : { waiting }),
      },
    };
  }

  /** The state of a connection for its health check, once it was opened. */
  private _connectionOf(name: string): { connection?: Connection } {
    const connection = connections.find('pubsub', name);
    return connection === undefined ? {} : { connection };
  }
}
