import {
  attachGuard,
  connections,
  DeveloperError,
  HookSet,
  sourceSettings,
  type ConfigClass,
  type ConfigRef,
  type HookTransport,
  type TransportHookOptions,
} from '@leyyo/core';
import { PUBSUB_DEFAULT_NAME, type PubsubBase, type PubsubSettings } from './base.ts';
import type { PubsubHook } from './hooks.ts';
import { pubsubs, type PubsubPoolImpl } from './pool.ts';

// The pool with the methods the package uses itself.
const pubsubPool = pubsubs as PubsubPoolImpl;

/**
 * Creates a pub/sub connection from where its settings come from, its name, `.native(...)` and
 * its own hooks (`.hook(...)`).
 */
export type PubsubFactory<D extends PubsubBase, O extends object, C extends object, L> = (
  settings: PubsubSettings<O, C>,
  name: string,
  native: L | undefined,
  hooks: HookSet<PubsubHook> | undefined,
) => D;

/**
 * What only the packages of leyyo use of a setup (`nam.1.6`).
 * @internal
 */
export interface PubsubSetupLeyyo<D extends PubsubBase> {
  /**
   * Creates the pubsub without adding it to the pool, for a package that owns it: no
   * `attachGuard`, no name in `pubsubs`; the package opens and closes it.
   * @throws {DeveloperError} `leyyo.pubsub.missing-options`, `leyyo.pubsub.no-config`,
   * `leyyo.pubsub.attached`.
   */
  build(): D;
}

/**
 * The setup of a pub/sub connection: `.configure(...)` (required), `.native(...)`, `.optional()`
 * and `.hook(...)` (optional), `.attach()` (optional). Each method but `.hook(...)` is called at most once; a setup
 * is attached once, and one left without `.attach()` is attached at the start. `L` is the type of
 * the library's own options.
 */
export class PubsubSetup<D extends PubsubBase, O extends object, C extends object = O, L = never> {
  private readonly _name: string;
  private readonly _create: PubsubFactory<D, O, C, L>;
  private readonly _own: ConfigClass<C> | undefined;
  private _given: { readonly value: O | ConfigRef<C> } | undefined;
  private _native: { readonly value: L } | undefined;
  private _hooks: HookSet<PubsubHook> | undefined;
  private _isUsed = false;
  private _isOptional = false;
  private _leyyo: PubsubSetupLeyyo<D> | undefined;

  /**
   * Takes the name given to `create`, how the pubsub is made and the driver's own config class
   * (none for a driver without one).
   */
  constructor(
    name: string | undefined,
    create: PubsubFactory<D, O, C, L>,
    own: ConfigClass<C> | undefined,
  ) {
    this._name = name ?? PUBSUB_DEFAULT_NAME;
    this._create = create;
    this._own = own;
    attachGuard.check({
      kind: 'pub/sub connection',
      name: this._name,
      owner: '@leyyo/pubsub',
      skipCreator: true,
    });
    pubsubPool.track(this);
  }

  /**
   * The settings of the connection: its options (`{ servers, channelPrefix }`), or its config,
   * read at bootstrap from the environment and the config files: the FQN token
   * (`PUBSUB_NATS_CONFIG`), the config class, or an arrow returning it. A connection named other
   * than `main` reads `<PREFIX>_<NAME>_*` (`PUBSUB_NATS_EVENTS_SERVERS`).
   * @throws {DeveloperError} `leyyo.pubsub.repeated-option`, `leyyo.pubsub.attached`.
   */
  configure(value: O | ConfigRef<C>): this {
    this._assertOpen();
    this._assertOnce(this._given, 'configure');
    this._given = { value };
    return this;
  }

  /**
   * The library's own options, which no environment variable carries (TLS objects, credentials,
   * timeouts of the client). Leyyo's own settings win over them; the driver says which.
   * @throws {DeveloperError} `leyyo.pubsub.repeated-option`, `leyyo.pubsub.attached`.
   */
  native(options: L): this {
    this._assertOpen();
    this._assertOnce(this._native, 'native');
    this._native = { value: options };
    return this;
  }

  /**
   * Makes the connection optional: the application starts without it. When it cannot open, it is
   * logged once as down and tried again in the background; its publishes fail at once with
   * `PubsubUnavailableError` until it is back, and its subscribers subscribe once it is back. Every
   * connection is required otherwise.
   * @throws {DeveloperError} `leyyo.pubsub.repeated-option`, `leyyo.pubsub.attached`.
   */
  optional(): this {
    this._assertOpen();
    this._assertOnce(this._isOptional ? true : undefined, 'optional');
    this._isOptional = true;
    connections.markOptional('pubsub', this._name);
    return this;
  }

  /**
   * Attaches a hook of this connection only (`docs/hooks.md` of leyyo/common-mono, section 1.1): a
   * `PubsubHook`, or a transport that sends its events on `pubsub.opened` and `pubsub.closed`. The
   * one setup method that may be called several times; each call adds a hook. A connection with
   * hooks of its own sends only to them, not to those of `pubsubs.hook(...)` or of every data
   * source, unless one of those was attached with `override: true`. Only the application attaches.
   * @throws {DeveloperError} `leyyo.core.pool.attach-in-construction`,
   * `leyyo.core.pool.attach-from-package` (`attachGuard`), `leyyo.pubsub.attached`.
   */
  hook(value: PubsubHook | HookTransport, options?: TransportHookOptions): this {
    this._assertOpen();
    this._hooks ??= new HookSet<PubsubHook>('pubsub', '@leyyo/pubsub');
    this._hooks.add(value, options);
    return this;
  }

  /**
   * Creates the pubsub and adds it to the pool; it opens at bootstrap.
   * @throws {DeveloperError} `leyyo.core.pool.attach-in-construction`,
   * `leyyo.core.pool.attach-from-package` (`attachGuard`), `leyyo.pubsub.missing-options` without
   * `.configure(...)`, `leyyo.pubsub.no-config`, `leyyo.pubsub.attached`,
   * `leyyo.pubsub.duplicate-name` and the checks of the pubsub.
   */
  attach(): D {
    this._assertOpen();
    attachGuard.check({ kind: 'pub/sub connection', name: this._name, owner: '@leyyo/pubsub' });
    const pubsub = this._build();
    pubsubPool.add(this, pubsub);
    return pubsub;
  }

  /**
   * The view of the setup for the packages of leyyo.
   * @internal
   */
  get $leyyo(): PubsubSetupLeyyo<D> {
    this._leyyo ??= {
      build: () => {
        this._assertOpen();
        const pubsub = this._build();
        pubsubPool.untrack(this);
        return pubsub;
      },
    };
    return this._leyyo;
  }

  /** Creates the pubsub from what the setup was given. */
  private _build(): D {
    if (this._given === undefined) {
      throw new DeveloperError(
        'leyyo.pubsub.missing-options',
        'A pubsub setup needs .configure(...) before .attach()',
        {
          name: this._name,
          method: 'configure',
          hint: 'A connection is built from its settings: the options themselves or the config section read at bootstrap.',
          fix: `Configure the "${this._name}" setup: .configure({ ... }) with the options or .configure(PUBSUB_REDIS_CONFIG) (the FQN of the driver's config).\nOr start with the static form: PubsubRedis.named('${this._name}').configure(...).`,
        },
      );
    }
    this._isUsed = true;
    const settings = sourceSettings.of(
      this._given.value,
      this._own,
      { area: 'pubsub', name: this._name },
      PUBSUB_DEFAULT_NAME,
    );
    return this._create(settings, this._name, this._native?.value, this._hooks);
  }

  private _assertOnce(value: unknown, method: string): void {
    if (value !== undefined) {
      throw new DeveloperError(
        'leyyo.pubsub.repeated-option',
        `.${method}() can be called once on a pubsub setup`,
        {
          method,
          hint: `Each setup method sets one group of settings; a second .${method}(...) would silently replace the first.`,
          fix: `Pass everything in one .${method}(...) call on the "${this._name}" setup; for a second connection create another setup: PubsubRedis.named('other-name').configure(...).`,
        },
      );
    }
  }

  private _assertOpen(): void {
    if (this._isUsed) {
      throw new DeveloperError(
        'leyyo.pubsub.attached',
        'This pubsub setup is already attached; create a new one',
        {
          name: this._name,
          hint: 'A setup builds its connection once, at .attach() or at the start; changing it afterwards would not reach the connection.',
          fix: `Call .configure(...), .native(...) and .hook(...) before .attach() on the "${this._name}" setup; for another connection create a new setup: PubsubRedis.named('other-name').configure(...).`,
        },
      );
    }
  }
}
