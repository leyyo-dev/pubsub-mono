import {
  attachGuard,
  type ConfigClass,
  type ConfigRef,
  connections,
  DeveloperError,
  HookSet,
  type HookTransport,
  setupChecks,
  sourceSettings,
  type TransportHookOptions,
} from '@leyyo/core';
import { PUBSUB_DEFAULT_NAME, type PubsubBase, type PubsubSettings } from './base.ts';
import type { PubsubHook } from './hooks.ts';
import { pubsubs } from './pool.ts';

// The pool with the methods the package uses itself.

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
   * @throws {DeveloperError} `leyyo.pubsub.missing-options`, `leyyo.core.config.no-config`,
   * `leyyo.core.setup.attached`.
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
    pubsubs.$leyyo.track(this);
  }

  /**
   * The settings of the connection: its options (`{ servers, channelPrefix }`), or its config,
   * read at bootstrap from the environment and the config files: the FQN token
   * (`PUBSUB_NATS_CONFIG`), the config class, or an arrow returning it. A connection named other
   * than `main` reads `<PREFIX>_<NAME>_*` (`PUBSUB_NATS_EVENTS_SERVERS`).
   * @throws {DeveloperError} `leyyo.core.setup.repeated-option`, `leyyo.core.setup.attached`.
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
   * @throws {DeveloperError} `leyyo.core.setup.repeated-option`, `leyyo.core.setup.attached`.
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
   * @throws {DeveloperError} `leyyo.core.setup.repeated-option`, `leyyo.core.setup.attached`.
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
   * `leyyo.core.pool.attach-from-package` (`attachGuard`), `leyyo.core.setup.attached`.
   */
  hook(value: PubsubHook | HookTransport, options?: TransportHookOptions): this {
    this._assertOpen();
    this._hooks ??= new HookSet<PubsubHook>('pubsub', '@leyyo/pubsub');
    this._hooks.add(value, options);
    return this;
  }

  /**
   * Creates the pubsub and adds it to the pool; it opens at bootstrap when it has subscribers or is
   * eager, else on its first publish.
   * @throws {DeveloperError} `leyyo.core.pool.attach-in-construction`,
   * `leyyo.core.pool.attach-from-package` (`attachGuard`), `leyyo.pubsub.missing-options` without
   * `.configure(...)`, `leyyo.core.config.no-config`, `leyyo.core.setup.attached`,
   * `leyyo.pubsub.duplicate-name` and the checks of the pubsub.
   */
  attach(): D {
    this._assertOpen();
    attachGuard.check({ kind: 'pub/sub connection', name: this._name, owner: '@leyyo/pubsub' });
    const pubsub = this._build();
    pubsubs.$leyyo.add(this, pubsub);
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
        // Also when the build fails: the caller has the error, and the pool must not build this
        // connection of another area again and report it at its next read.
        try {
          return this._build();
        } finally {
          pubsubs.$leyyo.untrack(this);
        }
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
          fix: `Configure the "${this._name}" setup: .configure({ ... }) with the options or .configure(${setupChecks.configTokenOf(this._className)}) (the FQN of the driver's config).\nOr start with the static form: ${this._className}.named('${this._name}').configure(...).`,
        },
      );
    }
    const settings = sourceSettings.of(
      this._given.value,
      this._own,
      { area: 'pubsub', name: this._name },
      PUBSUB_DEFAULT_NAME,
    );
    // Used only once built: a build that fails leaves the setup open, so the start reports
    // the real error, not `leyyo.core.setup.attached`.
    this._isUsed = true;
    return this._create(settings, this._name, this._native?.value, this._hooks);
  }

  private _assertOnce(value: unknown, method: string): void {
    setupChecks.once(value, method, {
      area: 'pubsub',
      name: this._name,
      className: this._className,
    });
  }

  /** The driver class this setup builds, for the examples of its errors (`Pubsub<Driver>` without a config, so a memory or third-party driver is never named after another one). */
  private get _className(): string {
    return setupChecks.classOf(this._own, 'Pubsub<Driver>');
  }

  private _assertOpen(): void {
    setupChecks.open(this._isUsed, {
      area: 'pubsub',
      name: this._name,
      className: this._className,
    });
  }
}
