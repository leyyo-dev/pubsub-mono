import { attachGuard, DeveloperError } from '@leyyo/core';
import type { PubSub, PubSubOptions } from './pub-sub.ts';
import { pubSubs, type PubSubPoolImpl } from './pool.ts';

// The pool with the methods the package uses itself.
const pubSubPool = pubSubs as PubSubPoolImpl;

/** Options a pub/sub setup collects, by setup method. */
export interface PubSubSetupOptions {
  readonly pubsub?: PubSubOptions;
}

/** Creates the connection from the collected options; a driver passes a closure over its constructor. */
export type PubSubFactory<C extends PubSub, O extends PubSubSetupOptions> = (
  options: Readonly<Partial<O>>,
  name: string | undefined,
) => C;

/**
 * The setup of a pub/sub connection: `.pubsub(...)`, the driver's own method, `.attach()`. Each
 * method is called at most once; a setup is attached once, and one never attached stops the start.
 */
export class PubSubSetup<C extends PubSub, O extends PubSubSetupOptions = PubSubSetupOptions> {
  private readonly _name: string | undefined;
  private readonly _create: PubSubFactory<C, O>;
  private readonly _options: Partial<O> = {};
  private _isUsed = false;

  /** Takes the name given to `create` and how the connection is made. */
  constructor(name: string | undefined, create: PubSubFactory<C, O>) {
    this._name = name;
    this._create = create;
    pubSubPool.track(this);
  }

  /** The Leyyo options every pub/sub connection takes. */
  pubsub(options: PubSubOptions): this {
    return this.set('pubsub', options);
  }

  /**
   * Creates the connection and adds it to the pool; it opens at bootstrap.
   * @throws {DeveloperError} `leyyo.core.pool.attach-in-construction`,
   * `leyyo.core.pool.attach-from-package` (`attachGuard`), `leyyo.pubsub.attached`,
   * `leyyo.pubsub.duplicate-name` and the checks of the connection.
   */
  attach(): C {
    this._assertOpen();
    attachGuard.check({
      kind: 'pub/sub connection',
      name: this._name ?? 'default',
      owner: '@leyyo/pubsub',
    });
    this._isUsed = true;
    const connection = this._create(this._options, this._name);
    pubSubPool.add(this, connection);
    return connection;
  }

  /**
   * Stores the options of one setup method.
   * @throws {DeveloperError} `leyyo.pubsub.repeated-option`, `leyyo.pubsub.attached`.
   */
  protected set<K extends keyof O>(key: K, value: O[K]): this {
    this._assertOpen();
    if (Object.hasOwn(this._options, key)) {
      throw new DeveloperError(
        'leyyo.pubsub.repeated-option',
        `.${String(key)}() can be called once on a pub/sub setup`,
        { method: String(key) },
      );
    }
    this._options[key] = value;
    return this;
  }

  private _assertOpen(): void {
    if (this._isUsed) {
      throw new DeveloperError(
        'leyyo.pubsub.attached',
        'This pub/sub setup is already attached; create a new one',
      );
    }
  }
}
