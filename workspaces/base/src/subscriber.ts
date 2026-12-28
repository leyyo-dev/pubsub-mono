import {
  callSignal,
  builtin,
  callDeadline,
  compileHandler,
  connections,
  container as globalContainer,
  defineEndpoint,
  defineHost,
  DeveloperError,
  isolated,
  type IsolatedTarget,
  lazyFqnOf,
  lazyHost,
  lazyRecords,
  logger,
  messagingPolicyTool,
  nameOf,
  registry,
  setupError,
  stereotypes,
  token,
  type AnyClass,
  type CompileOptions,
  type HandlerPlan,
  type LazyEntryLike,
  type LazyHost,
  type LazyHostData,
  type LazyRecord,
  type MessagingTarget,
  testResets,
} from '@leyyo/core';
import {
  type DeliverResult,
  PUBSUB_DEFAULT_NAME,
  type PubsubMessage,
  type SubscribeOptions,
  type Subscription,
  type WireMessage,
} from './base.ts';
import { DeliveryModeItems, type DeliveryMode } from './delivery-mode.ts';
import { PubsubUnavailableError } from './errors/pubsub-unavailable.error.ts';
import { pubsubs } from './pool.ts';
import { FQN } from './leyyo/namespace.ts';

const log = logger.named(FQN.of('SubscriberPool'));

/** A subscriber method of an optional connection that is down, subscribed once it is back. */
interface WaitingSubscriber {
  /** The class name of a decorated subscriber, the FQN of a lazy one. */
  readonly name: string;
  readonly connection: string;
  readonly options: SubscribeOptions;
}

/** A subscription of a subscriber, findable by its connection and channels for `deliver`. */
interface MountedSubscriber {
  readonly connection: string;
  readonly subscription: Subscription;
  readonly mode: DeliveryMode;
}

/** A subscriber class compiled by `prepare`: its methods, subscribed together by `mount` or `start`. */
interface PreparedSubscriber {
  /** The class name of a decorated subscriber, the FQN of a lazy one. */
  readonly name: string;
  readonly connection: string;
  /** How its methods take their messages; one mode for the class. */
  readonly mode: DeliveryMode;
  readonly methods: readonly WaitingSubscriber[];
}

/** The `@OnChannel` methods of a subscriber class, compiled: the plan of each channel or pattern. */
type CompiledSubscriber = ReadonlyMap<string, HandlerPlan>;

/**
 * A lazy subscriber, its class loaded on its first message: declared with `subscribers.lazy`, or a
 * class of `@Lazy()` known from its record (`src/leyyo/gen/lazy.ts` of `leyyo extract`).
 */
interface LazySubscriber {
  readonly options: LazySubscriberOptions;
  readonly host: LazyHost<CompiledSubscriber>;
  /**
   * Known from its record: its class keeps the declaration (`@Subscriber`, `@OnChannel`), compared
   * with the record when it loads; one of `subscribers.lazy` declares nothing on its class.
   */
  readonly isRecorded: boolean;
  /** The compile options of `prepare`, which the load of the class uses. */
  compile: CompileOptions;
  /**
   * The class of a subscriber of `@Lazy() @Isolated()` (its record says `isolated`): every message
   * runs in a worker thread of its own (`isolated.run`), which loads the class; this process never
   * does.
   */
  readonly isolated?: IsolatedTarget;
}

/**
 * A message of an isolated subscriber as it crosses into its worker thread: the message without
 * its signal, which the worker thread takes from its call.
 */
type IsolatedMessage = Omit<PubsubMessage, 'signal'>;

/** The name of the invoker that handles a message of an isolated subscriber in its worker thread. */
const MESSAGE_INVOKER = 'leyyo.pubsub.message';

/** Options of `@Subscriber`; they hold for every channel of the class. */
export interface SubscriberOptions {
  /** The pub/sub connection it listens on; `main` when left out. */
  readonly pubsub?: string;
}

/**
 * Options of `subscribers.lazy`: those of `@Subscriber` and the channels its `@OnChannel` methods
 * handle, read at start without importing the class (its one declaration).
 */
export interface LazySubscriberOptions extends SubscriberOptions {
  /**
   * The channels or patterns, by name or by their policy, subscribed at start; each is handled by
   * the `@OnChannel` method of the class that names it, and the class names no other.
   */
  readonly channels: readonly MessagingTarget[];
}

/** The message a subscriber method handles: `ctx.get(CHANNEL_MESSAGE)` for its channel and headers. */
export const CHANNEL_MESSAGE = token<PubsubMessage>(FQN.of('ChannelMessage'));

declare module '@leyyo/core' {
  interface StereotypeMap {
    subscriber: true;
  }
}

// The registry is global and tests load the package again, so it is defined once.
if (!stereotypes.has('subscriber')) {
  stereotypes.define('subscriber', {
    description: 'A class that handles the messages of pub/sub channels',
    suffix: 'subscriber',
    overrides: ['service', 'host'],
  });
}

const subscriberDef = builtin(FQN.of('Subscriber'), () =>
  defineHost<SubscriberOptions | undefined>({
    fqn: FQN.of('Subscriber'),
    context: 'event',
    stereotype: 'subscriber',
  }),
);

const onChannelDef = builtin(FQN.of('OnChannel'), () =>
  defineEndpoint<readonly MessagingTarget[]>({
    fqn: FQN.of('OnChannel'),
    context: 'event',
    validate: (channels) => {
      if (channels.length === 0) {
        throw new DeveloperError(
          'leyyo.pubsub.no-channels',
          '@OnChannel takes at least a channel',
          {
            hint: 'An @OnChannel method handles the messages of the channels it is given; with none it would never run.',
            fix: "Give at least one channel or pattern: @OnChannel('caches.entry-changed') or @OnChannel('caches.*').",
          },
        );
      }
    },
  }),
);

/**
 * A class whose `@OnChannel` methods handle the messages of pub/sub channels, the pub/sub side of
 * a controller. Every instance of the service receives every message; subscribers are injectable.
 * ```ts
 * @Subscriber()
 * export class LocalCacheSubscriber {
 *   @OnChannel('caches.entry-changed')
 *   @Input(EntryChangedDto)
 *   async changed(data: EntryChangedDto): Promise<void> { ... }
 * }
 * ```
 */
export const Subscriber = subscriberDef.factory((options?: SubscriberOptions) =>
  subscriberDef.decorate(options),
);

/**
 * A method of a `@Subscriber` that handles the messages of channels or patterns (`orders.*`). The
 * data goes through `@Input` first; data that does not pass it is logged and dropped. A channel may
 * be given by its policy (`MessagingPolicy` of `@leyyo/core`): `@OnChannel(EntryChanged)`; a
 * service outside its readers is refused at bootstrap.
 */
export const OnChannel = onChannelDef.factory(
  (channel: MessagingTarget, ...more: MessagingTarget[]) =>
    onChannelDef.decorate([channel, ...more]),
);

/** Options of `subscribers.mount`. */
export interface SubscriberMountOptions extends CompileOptions {
  /** Outcome of the serve phase for drivers that defer delivery. */
  readonly activationOutcome?: Promise<boolean>;
  /**
   * The subscriber classes; by default every `@Subscriber` class of `container` (the global one by
   * default), so an application with its own `classes` mounts only its own.
   */
  readonly subscribers?: readonly AnyClass[];
  /**
   * How the subscribers take their messages: `pull` listens through the drivers; `push` never
   * listens, and the platform hands the messages in with `subscribers.deliver(...)`
   * (`docs/edge.md` E10 of leyyo/common-mono). The mode of `useMode` when left out (`pull` by
   * default).
   */
  readonly mode?: DeliveryMode;
}

/** Options of `subscribers.deliver`: the messages a platform pushed, and where they travelled. */
export interface SubscriberDeliverOptions {
  /** The connection of the subscribers; `main` when left out. */
  readonly pubsub?: string;
  /**
   * The channel the messages were published to, by name or by its policy, without the
   * connection's `channelPrefix` (as the handlers see it); the prefix is added here.
   */
  readonly channel: MessagingTarget;
  /** The messages, built by the host from the platform's (`WireMessage`). */
  readonly messages: readonly WireMessage[];
}

/** The subscribers of the process: subscribed once, after the connections are open. */
export interface SubscriberPool {
  /**
   * Compiles the subscriber methods, before any connection opens: each class in `pull` mode
   * becomes an inbound user of its connection (`use(cls, 'inbound')` of `@leyyo/core`), so the
   * connection opens at start, and `mount` subscribes it. The subscribers of a connection whose
   * listeners are off (`listeners: false`, `PUBSUB_<DRIVER>_LISTENERS=off`, `PUBSUB_LISTENERS=off`)
   * are held back instead, logged once at `info`, until `start`. `PubsubHost` calls it at
   * bootstrap. A subscriber whose connection is not attached yet is compiled and kept
   * (`unattached`) until `prepareLate` of its connection; `mount` refuses the ones still left
   * (`leyyo.pubsub.not-found`).
   * @throws {DeveloperError} `leyyo.pubsub.duplicate-channel`,
   * `leyyo.core.connections.inbound-on-outbound` for a subscriber of an outbound driver, and the
   * checks of `compileHandler`; for a lazy subscriber `leyyo.pubsub.lazy-without-unit` when no
   * unit lists its FQN, and `leyyo.pubsub.lazy-declared-twice` for its class imported before the
   * start with options on `@Subscriber`; `leyyo.pubsub.duplicate-subscriber` for a record that
   * `subscribers.lazy` declares too, `leyyo.pubsub.no-channels` for a record without a channel,
   * and `leyyo.pubsub.request-inbound` for a subscriber in `pull` mode on a connection of the
   * request scope.
   *
   * A class of `@Lazy()` with a record (`lazyRecords.of('subscriber')`, registered by
   * `src/leyyo/gen/lazy.ts`) subscribes from the record, importing nothing, and loads on its first
   * message; its class is compared with the record then (`lazyRecords.verify`: a stale record is a
   * developer warning, and a message of a recorded channel its class no longer handles fails, logged
   * and dropped like any failed message). Such a class loaded at start anyway is mounted as an
   * eager subscriber, from its class, and compared with its record there.
   */
  prepare(options?: SubscriberMountOptions): void;
  /**
   * Declares a lazy subscriber: a subscriber known by the FQN of its class (or its `lazyEntry`
   * handle), which subscribes at start like any subscriber (an inbound user of its connection),
   * one subscription per declared channel, while its file is imported only when its first message
   * comes. The FQN is an entry of a unit (`defineUnit` of `@leyyo/core`), loaded through the
   * catalog into the application's container; the class has `@Fqn(fqn)`, `@Subscriber()` without
   * options and an `@OnChannel` method naming each declared channel. A load that fails fails that
   * message, which is logged and dropped like any failed message (at most once), and the next
   * message loads again; the subscription never stops for it. A class mounted with `@Subscriber`
   * alone stays eager. Called before the application starts (where the units are defined).
   * ```ts
   * subscribers.lazy('velo.reports.ReportSubscriber', { channels: ['caches.entry-changed'] });
   * ```
   * @throws {DeveloperError} `leyyo.pubsub.invalid-subscriber` for a malformed FQN,
   * `leyyo.pubsub.no-channels`, `leyyo.pubsub.duplicate-subscriber` for an FQN declared already,
   * `leyyo.pubsub.lazy-after-start` once the subscribers were prepared.
   */
  lazy(entry: LazyEntryLike, options: LazySubscriberOptions): void;
  /**
   * Subscribes each prepared class with its channels (`prepare` runs first, with these options,
   * when nothing was prepared). A subscriber of an optional connection that is down waits for it
   * (`mountWaiting`). `PubsubHost` calls it during serve.
   * @throws {DeveloperError} the checks of `prepare` and of `subscribe`, and
   * `leyyo.pubsub.not-found` for a subscriber whose connection is still not attached (nothing is
   * subscribed then).
   */
  mount(options?: SubscriberMountOptions): Promise<void>;
  /**
   * Takes in the subscribers that `prepare` kept for a connection attached after it (record-39),
   * as `prepare` does for one attached in time: each becomes an inbound user of the connection, so
   * it opens at its start, or is held back when its subscribers are off. The next `mount`
   * subscribes them. `PubsubHost` calls it as the connection is attached, after it made the
   * connection known to `connections`. After `mount` there is nothing to take in: `mount` refused
   * what was left, so a connection attached while the application runs has no prepared subscriber.
   * @throws {DeveloperError} `leyyo.core.connections.inbound-on-outbound` and
   * `leyyo.pubsub.request-inbound`, as `prepare`.
   */
  prepareLate(pubsub: string): void;
  /**
   * The names of the connections that prepared subscribers name and that are not attached, each
   * once.
   */
  unattached(): readonly string[];
  /**
   * Starts the subscribers held back at start (`prepare`), of one connection or of all; their
   * connection opens when it is not open yet. A subscriber of an optional connection that is down
   * waits for it. Called by the application (a command, a hub message) when the pod should take
   * messages.
   * @throws {PubsubUnavailableError} what `subscribe` throws for a required connection.
   */
  start(connection?: string): Promise<void>;
  /** The subscriber classes held back at start, of one connection or of all, not started yet. */
  held(connection?: string): readonly string[];
  /**
   * Subscribes the subscribers of an optional connection that was down when they were mounted: the
   * restore of the connection (`ConnectionSpec.restore` of `@leyyo/core`), run by the core each
   * time it is back. A subscriber that cannot subscribe keeps waiting; the first error comes out,
   * so the core runs it again with backoff (an unavailable error marks the connection down, and its
   * return runs it again). A developer error (a mistake of the setup) never heals: that subscriber
   * is dropped and logged as `error`.
   * @throws {Error} the first error of a subscriber that could not subscribe.
   */
  mountWaiting(connection: string): Promise<void>;
  /** The subscriber classes waiting for their connection to take them, of one connection or of all. */
  waiting(connection?: string): readonly string[];
  /**
   * Sets how the next `prepare` / `mount` subscribes the subscribers when its options say nothing:
   * `push` where a platform hands the messages over (an edge runtime's queue, a push subscription,
   * a webhook), so `PubsubHost` mounts them that way at bootstrap. A pushed subscriber listens on
   * nothing: it opens no connection at start (the connection opens on its first publish). Call it
   * before the start; subscribers mounted already keep their mode.
   * @throws {DeveloperError} `leyyo.pubsub.invalid-options` for another mode.
   */
  useMode(mode: DeliveryMode): void;
  /** The mode `prepare` and `mount` use when their options say nothing; `pull` by default. */
  readonly mode: DeliveryMode;
  /**
   * Hands messages a platform pushed on a channel to the `@OnChannel` methods mounted with
   * `mode: 'push'` whose channels or patterns match it (lazy ones load on their first message),
   * and answers a `DeliverResult` per message in their order (`PubsubBase.deliver`): the worst of
   * its subscribers, `failed`, `invalid`, `dropped`, then `ok`. Nothing is tried again (at most
   * once), so pub/sub has no retry mode: the platform decides what a `failed` message is worth.
   * After `stop` (a shutdown) every message answers `dropped`: the subscribers are gone.
   * ```ts
   * export default {
   *   async queue(batch) {
   *     const results = await subscribers.deliver({
   *       channel: 'caches.entry-changed',
   *       messages: batch.messages.map((m) => ({ value: JSON.stringify(m.body), headers: {}, messageId: m.id })),
   *     });
   *     batch.messages.forEach((m, i) => (results[i] === 'failed' ? m.retry() : m.ack()));
   *   },
   * };
   * ```
   * @throws {DeveloperError} `leyyo.pubsub.not-found` for an unknown connection,
   * `leyyo.pubsub.no-push-subscriber` when no subscriber of the channel is mounted on it, and
   * `leyyo.pubsub.not-push` when those of the channel are all mounted with `mode: 'pull'`.
   */
  deliver(options: SubscriberDeliverOptions): Promise<DeliverResult[]>;
  /** Stops every subscription; `PubsubHost` calls it at shutdown, before the connections close. */
  stop(): Promise<void>;
  /**
   * The running subscriptions, one per `@OnChannel` method, and one per declared channel of a
   * lazy subscriber.
   */
  list(): Subscription[];
  /**
   * Only for tests: forgets the subscriptions, the prepared, held and waiting subscribers without
   * stopping them, and the mode.
   */
  $testReset(): void;
}

class SubscriberPoolImpl implements SubscriberPool {
  private readonly _subscriptions: MountedSubscriber[] = [];
  private _mode: DeliveryMode = 'pull';
  /** Set by `stop` (a shutdown), cleared by the next `prepare`. */
  private _isStopped = false;
  private readonly _waiting: WaitingSubscriber[] = [];
  /** The subscribers `prepare` compiled for `mount`. */
  private _prepared: PreparedSubscriber[] | undefined;
  /** The subscribers held back at start, until `start`. */
  private readonly _held: PreparedSubscriber[] = [];
  /** The lazy subscribers declared (`lazy`), by FQN; prepared with the others. */
  private readonly _lazy = new Map<string, LazySubscriber>();
  /** Whether `prepare` ran; a lazy subscriber declared later would never subscribe. */
  private _isPrepared = false;
  /** The subscribers compiled by `prepare` whose connection was not attached, until `prepareLate`. */
  private readonly _unattached: PreparedSubscriber[] = [];

  get mode(): DeliveryMode {
    return this._mode;
  }

  useMode(mode: DeliveryMode): void {
    this._mode = this._checkMode(mode);
  }

  lazy(entry: LazyEntryLike, options: LazySubscriberOptions): void {
    const host = this._lazyHost(entry);
    const fqn = host.fqn;
    if (options.channels.length === 0) {
      throw new DeveloperError(
        'leyyo.pubsub.no-channels',
        'subscribers.lazy takes at least a channel',
        {
          subscriber: fqn,
          hint: 'A lazy subscriber subscribes at start to the channels it declares, before its class is loaded; with none it would never run.',
          fix: `subscribers.lazy('${fqn}', { channels: ['caches.entry-changed'] }).`,
        },
      );
    }
    if (this._isPrepared) {
      throw new DeveloperError(
        'leyyo.pubsub.lazy-after-start',
        `The lazy subscriber ${fqn} is declared after the subscribers were prepared`,
        {
          subscriber: fqn,
          hint: 'Subscribers subscribe once, when the connections open at bootstrap; a subscriber declared later would never subscribe.',
          fix: `Call subscribers.lazy('${fqn}', { ... }) where the units are defined, before the application starts.`,
        },
      );
    }
    if (this._lazy.has(fqn)) {
      throw new DeveloperError(
        'leyyo.pubsub.duplicate-subscriber',
        `The lazy subscriber ${fqn} is declared twice`,
        {
          subscriber: fqn,
          hint: 'A lazy subscriber is known by its FQN and subscribes once to each of its channels, so it is declared once.',
          fix: `Declare ${fqn} once with subscribers.lazy('${fqn}', { ... }), with all its channels.`,
        },
      );
    }
    this._lazy.set(fqn, { options, host, isRecorded: false, compile: {} });
  }

  prepare(options: SubscriberMountOptions = {}): void {
    const {
      container = globalContainer,
      subscribers = container.classesBy(subscriberDef),
      mode = this._mode,
      ...given
    } = options;
    this._checkMode(mode);
    const compile = { ...given, container };
    this._isPrepared = true;
    this._isStopped = false;
    this._unattached.length = 0;
    const entries: PreparedSubscriber[] = [];
    const records = new Map<string, LazyRecord>();
    for (const record of lazyRecords.of('subscriber')) {
      if (this._lazy.get(record.fqn)?.isRecorded === false) {
        throw setupError(
          'leyyo.pubsub.duplicate-subscriber',
          `The subscriber ${record.fqn} is marked @Lazy() and declared with subscribers.lazy as well`,
          {
            subscriber: record.fqn,
            file: record.file,
            hint: 'A subscriber is known by its FQN and subscribes once to each of its channels, so it has one declaration: the record leyyo extract wrote of its @Lazy() class, or subscribers.lazy.',
            fix: `Keep @Lazy() on the class and remove subscribers.lazy('${record.fqn}', { ... }), or the other way round.`,
          },
        );
      }
      records.set(record.fqn, record);
    }
    for (const cls of subscribers) {
      const fqn = nameOf(cls);
      const declared = this._lazy.get(fqn);
      if (declared !== undefined && !declared.isRecorded) {
        // A lazy subscriber's class imported before the start (by other code): its declaration is
        // still the lazy one, and the class may declare nothing.
        this._checkLazyClass(cls, fqn);
        continue;
      }
      if (records.delete(fqn)) {
        // A class of `@Lazy()` loaded at start (core warns of it, unless `LEYYO_LAZY=off`) is
        // mounted as an eager one, from its class; its record is only compared with the class.
        this._lazy.delete(fqn);
        lazyRecords.verify(fqn, this._recordDataOf(cls));
      }
      entries.push(this._prepare(cls, compile, mode));
    }
    // The classes of `@Lazy()` not loaded: subscribed from their records, importing nothing.
    for (const record of records.values()) {
      this._lazy.set(record.fqn, this._fromRecord(record));
    }
    for (const [fqn, declared] of this._lazy) {
      declared.host.check();
      declared.compile = compile;
      entries.push(this._prepareLazy(fqn, declared, mode));
    }
    // One whose connection is not attached yet waits for it (`prepareLate`, record-39).
    const attached = entries.filter((e) => pubsubs.find(e.connection) !== undefined);
    this._unattached.push(...entries.filter((e) => !attached.includes(e)));
    this._prepared = this._assign(attached);
  }

  prepareLate(pubsub: string): void {
    const late = this._unattached.filter((u) => u.connection === pubsub);
    for (const entry of late) {
      this._unattached.splice(this._unattached.indexOf(entry), 1);
    }
    // `_prepared` is there while one is unattached: `mount` refuses to run with any left.
    this._prepared?.push(...this._assign(late));
  }

  unattached(): readonly string[] {
    return [...new Set(this._unattached.map((u) => u.connection))];
  }

  /**
   * Makes each compiled subscriber a user of its attached connection and gives back the ones to
   * subscribe; those of a connection whose subscribers are off are held back, logged once per
   * connection.
   */
  private _assign(entries: readonly PreparedSubscriber[]): PreparedSubscriber[] {
    const prepared: PreparedSubscriber[] = [];
    const held = new Map<string, string[]>();
    for (const entry of entries) {
      const { mode } = entry;
      const connection = connections.find('pubsub', entry.connection);
      if (mode !== 'push') {
        this._checkScope(entry.name, entry.connection);
      }
      if (pubsubs.get(entry.connection).$leyyo.isListening()) {
        // The class listens on the connection (`usedBy` of /infra/ready); one that pulls is an
        // inbound user, which opens it at start. One in `push` mode never listens through it.
        connection?.use(entry.name, mode === 'push' ? undefined : 'inbound');
        prepared.push(entry);
        continue;
      }
      if (mode !== 'push') {
        connection?.assertInbound(entry.name);
      }
      connection?.use(entry.name);
      this._held.push(entry);
      held.set(entry.connection, [...(held.get(entry.connection) ?? []), entry.name]);
    }
    for (const [connection, names] of held) {
      log.info('subscribers held back until subscribers.start(...)', {
        pubsub: connection,
        subscribers: names,
      });
    }
    return prepared;
  }

  async mount(options: SubscriberMountOptions = {}): Promise<void> {
    if (this._prepared === undefined) {
      this.prepare(options);
    }
    const [missing] = this._unattached;
    if (missing !== undefined) {
      // As before record-39: a subscriber whose connection is never attached stops the start.
      pubsubs.get(missing.connection);
    }
    const prepared = this._prepared ?? [];
    this._prepared = undefined;
    for (const entry of prepared) {
      this._subscriptions.push(...(await this._subscribe(entry, options.activationOutcome)));
    }
  }

  async start(connection?: string): Promise<void> {
    for (const entry of this._held.filter(
      (h) => connection === undefined || h.connection === connection,
    )) {
      this._held.splice(this._held.indexOf(entry), 1);
      const pulls = entry.methods.some((m) => m.options.mode !== 'push');
      connections.find('pubsub', entry.connection)?.use(entry.name, pulls ? 'inbound' : undefined);
      this._subscriptions.push(...(await this._subscribe(entry)));
    }
  }

  held(connection?: string): readonly string[] {
    return this._held
      .filter((h) => connection === undefined || h.connection === connection)
      .map((h) => h.name);
  }

  async mountWaiting(connection: string): Promise<void> {
    let failure: { readonly error: unknown } | undefined;
    for (const entry of this._waiting.filter((w) => w.connection === connection)) {
      try {
        const subscription = await pubsubs.get(connection).subscribe(entry.options);
        this._waiting.splice(this._waiting.indexOf(entry), 1);
        this._add(entry, subscription);
      } catch (e) {
        if (this._isDown(connection, e)) {
          // Down again: the core marks it down and runs this again once it is back.
          throw e;
        }
        if (e instanceof DeveloperError) {
          // A mistake of the setup never heals by trying again: dropped, loudly.
          this._waiting.splice(this._waiting.indexOf(entry), 1);
          log.error('a subscriber could not subscribe', e, { connection, subscriber: entry.name });
          continue;
        }
        // Kept waiting, never dropped: the core runs this again with backoff.
        log.debug('a subscriber could not subscribe', e, { connection, subscriber: entry.name });
        failure ??= { error: e };
      }
    }
    if (failure !== undefined) {
      throw failure.error;
    }
  }

  waiting(connection?: string): readonly string[] {
    return [
      ...new Set(
        this._waiting
          .filter((w) => connection === undefined || w.connection === connection)
          .map((w) => w.name),
      ),
    ];
  }

  async deliver(options: SubscriberDeliverOptions): Promise<DeliverResult[]> {
    const { pubsub: given, channel: target, messages } = options;
    const found = pubsubs.get(given);
    const connection = found.name;
    const channel = messagingPolicyTool.nameOf(target);
    const reading = this._subscriptions.filter(
      (m) =>
        m.connection === connection &&
        m.subscription.channels.some((c) => this._matches(c, channel)),
    );
    if (reading.some((m) => m.mode === 'push')) {
      const prefix = found.$leyyo.options().channelPrefix;
      return found.deliver(prefix === undefined ? channel : `${prefix}.${channel}`, messages);
    }
    if (this._isStopped) {
      // A shutdown: the subscribers are gone, and pub/sub keeps nothing (at most once).
      return messages.map(() => 'dropped');
    }
    if (reading.length > 0) {
      throw new DeveloperError(
        'leyyo.pubsub.not-push',
        `The subscribers of ${channel} listen through the driver`,
        {
          connection,
          driver: found.tech,
          channel,
          hint: 'A subscriber mounted with mode pull takes its messages from the driver; only one mounted with mode push takes what subscribers.deliver(...) hands in, so a message never comes twice.',
          fix: "Mount the subscribers with mode push: subscribers.useMode('push') before the start.",
        },
      );
    }
    throw new DeveloperError(
      'leyyo.pubsub.no-push-subscriber',
      `No subscriber handles the messages of ${channel}`,
      {
        connection,
        driver: found.tech,
        channel,
        hint: 'subscribers.deliver(...) hands a message to the @OnChannel methods of its channel on its connection, mounted at the start; none is mounted for this channel here.',
        fix: `Add an @OnChannel('${channel}') method to a @Subscriber class of the application (on connection ${connection}), and mount the subscribers with mode push: subscribers.useMode('push') before the start.`,
      },
    );
  }

  async stop(): Promise<void> {
    this._isStopped = true;
    this._waiting.length = 0;
    this._held.length = 0;
    this._unattached.length = 0;
    this._prepared = undefined;
    const running = this._subscriptions.splice(0);
    await Promise.allSettled(running.map((m) => m.subscription.stop()));
  }

  list(): Subscription[] {
    return this._subscriptions.map((m) => m.subscription);
  }

  $testReset(): void {
    this._subscriptions.length = 0;
    this._mode = 'pull';
    this._isStopped = false;
    this._waiting.length = 0;
    this._held.length = 0;
    this._prepared = undefined;
    this._lazy.clear();
    this._isPrepared = false;
    this._unattached.length = 0;
  }

  /** Keeps a subscription, findable by its connection and channels for `deliver`. */
  private _add(entry: WaitingSubscriber, subscription: Subscription): void {
    this._subscriptions.push({
      connection: entry.connection,
      subscription,
      mode: entry.options.mode ?? 'pull',
    });
  }

  /** Whether a channel or pattern of a subscription (`*` for one segment) matches a channel. */
  private _matches(given: string, channel: string): boolean {
    const wanted = given.split('.');
    const segments = channel.split('.');
    return (
      wanted.length === segments.length &&
      wanted.every((w, index) => w === '*' || w === segments[index])
    );
  }

  /** @throws {DeveloperError} `leyyo.pubsub.invalid-options` for a mode that is not pull or push. */
  private _checkMode(mode: DeliveryMode): DeliveryMode {
    if (!(DeliveryModeItems as readonly string[]).includes(mode)) {
      throw new DeveloperError('leyyo.pubsub.invalid-options', "A mode is 'pull' or 'push'", {
        option: 'mode',
        value: mode,
        hint: 'pull listens through the driver per @OnChannel method; push listens on nothing and takes the messages a platform hands over through subscribers.deliver(...).',
        fix: "Give 'pull' (the default) or 'push': subscribers.useMode('push').",
      });
    }
    return mode;
  }

  /**
   * Refuses a subscriber that takes its messages on a connection of the request scope: it holds its
   * consumer open for the life of the process, a client of that scope lives for one request.
   * @throws {DeveloperError} `leyyo.pubsub.request-inbound`.
   */
  private _checkScope(name: string, connection: string): void {
    const found = pubsubs.get(connection);
    if (found.connectionScope !== 'request') {
      return;
    }
    throw new DeveloperError(
      'leyyo.pubsub.request-inbound',
      `The subscriber ${name} takes its messages on ${connection}, which opens a client per request`,
      {
        connection,
        driver: found.tech,
        subscriber: name,
        hint: 'A subscriber holds its consumer open for the life of the process; a connection of the request scope closes its client with each request, so the consumer would close with it.',
        fix: `Mount the subscriber on a connection of the process scope (leave connectionScope out of ${connection}), or deliver its messages with mode: 'push'.`,
      },
    );
  }

  /** Whether the error is of an optional connection that is down; its subscribers wait for it then. */
  private _isDown(connection: string, e: unknown): boolean {
    const state = connections.find('pubsub', connection);
    return e instanceof PubsubUnavailableError && state !== undefined && !state.isRequired;
  }

  /** Compiles the `@OnChannel` methods of a class into what `_subscribe` subscribes. */
  private _prepare(cls: AnyClass, compile: CompileOptions, mode: DeliveryMode): PreparedSubscriber {
    const options = this._classOptions(cls) ?? {};
    const connection = options.pubsub ?? PUBSUB_DEFAULT_NAME;
    const methods = this._compile(cls, compile);
    return {
      name: cls.name,
      connection,
      mode,
      methods: methods.map(({ plan, channels }) => ({
        name: cls.name,
        connection,
        options: {
          channels,
          mode,
          handler: (message) => this._handle(plan, message),
        },
      })),
    };
  }

  /**
   * The subscriptions of a lazy subscriber from its declaration, one per channel, importing
   * nothing: each handler loads the class on the first message (once; a failed load fails that
   * message and the next one loads again) and runs the method of its channel.
   */
  private _prepareLazy(
    fqn: string,
    declared: LazySubscriber,
    mode: DeliveryMode,
  ): PreparedSubscriber {
    const { options, host } = declared;
    const container = declared.compile.container;
    const connection = options.pubsub ?? PUBSUB_DEFAULT_NAME;
    return {
      name: fqn,
      connection,
      mode,
      methods: options.channels.map((target) => {
        const channel = messagingPolicyTool.nameOf(target);
        return {
          name: fqn,
          connection,
          options: {
            channels: [target],
            mode,
            handler: async (message: PubsubMessage) => {
              if (declared.isolated !== undefined) {
                await this._runIsolated(declared.isolated, channel, message);
                return;
              }
              const loaded = await host.load(container === undefined ? {} : { container });
              const plan = loaded.get(channel);
              if (plan === undefined) {
                // Only for a stale record: a channel it subscribed that its class no longer
                // handles. The message fails (logged, dropped) instead of passing unhandled.
                throw new DeveloperError(
                  'leyyo.pubsub.lazy-channels-mismatch',
                  `The class of the lazy subscriber ${fqn} handles no ${channel}`,
                  {
                    subscriber: fqn,
                    channel,
                    hint: 'The subscriber subscribed at start to the channels of its record; its class, loaded since, has no @OnChannel method of this one, so leyyo extract was not run after the class changed.',
                    fix: 'Run leyyo extract (npm run dev keeps it fresh) and start again.',
                  },
                );
              }
              await this._handle(plan, message);
            },
          },
        };
      }),
    };
  }

  /**
   * The declaration of a lazy subscriber through `lazyHost` of `@leyyo/core`, with the pub/sub
   * errors.
   * @throws {DeveloperError} `leyyo.pubsub.invalid-subscriber` for a malformed FQN.
   */
  private _lazyHost(entry: LazyEntryLike): LazyHost<CompiledSubscriber> {
    return lazyHost<CompiledSubscriber>(entry, {
      errors: {
        invalid: (subscriber) =>
          new DeveloperError(
            'leyyo.pubsub.invalid-subscriber',
            `Invalid FQN of a lazy subscriber: ${subscriber}`,
            {
              subscriber,
              hint: 'A lazy subscriber is known by the FQN of its class, the entry of a unit that imports its file; the FQN is a dotted name.',
              fix: "subscribers.lazy('velo.reports.ReportSubscriber', { channels: ['caches.entry-changed'] }), with @Fqn('velo.reports.ReportSubscriber') on the class.",
            },
          ),
        unlisted: (subscriber) =>
          setupError(
            'leyyo.pubsub.lazy-without-unit',
            `The lazy subscriber ${subscriber} is the entry of no unit`,
            {
              subscriber,
              hint: 'A lazy subscriber is imported through the catalog of @leyyo/core, which finds its file by the entry of a unit; no defined unit lists the FQN.',
              fix: `defineUnit('velo.reports.ReportsUnit', { entries: { '${subscriber}': () => import('./report.subscriber.ts') } });\nand check both FQNs for a typo.`,
            },
          ),
        loadFailed: (e, subscriber) =>
          DeveloperError.from(e, `The lazy subscriber ${subscriber} could not be loaded`, {
            $code: 'leyyo.pubsub.lazy-load-failed',
            subscriber,
            hint: 'A lazy subscriber is imported through the entry of its unit when its first message comes; the import failed (a missing module, an error at its top level, a dependency of the unit). The message is logged and dropped like any failed message, and the next one loads again.',
            fix: `Check the entry of ${subscriber} in its unit: entries: { '${subscriber}': () => import('./report.subscriber.ts') }, and that the module loads on its own.`,
          }),
      },
      prepare: (target, subscriber) => this._compileLazy(target, subscriber),
      onLoaded: (_loaded, loadMs) => {
        log.info('lazy subscriber loaded', { subscriber: lazyFqnOf(entry), loadMs });
      },
    });
  }

  /**
   * Checks that the class the catalog gave for a lazy subscriber is a subscriber for its declared
   * channels, and compiles it: the plan of each channel.
   * @throws {DeveloperError} `leyyo.pubsub.lazy-not-a-subscriber`,
   * `leyyo.pubsub.lazy-declared-twice`, `leyyo.pubsub.lazy-channels-mismatch`, and the checks of
   * `compileHandler`.
   */
  private _compileLazy(target: object, fqn: string): CompiledSubscriber {
    const declared = this._lazy.get(fqn);
    const cls = target as AnyClass;
    if (
      typeof target !== 'function' ||
      !registry.has(cls, subscriberDef) ||
      declared === undefined
    ) {
      throw new DeveloperError(
        'leyyo.pubsub.lazy-not-a-subscriber',
        `The lazy subscriber ${fqn} is not a class of @Subscriber`,
        {
          subscriber: fqn,
          hint: 'The FQN of a lazy subscriber names its subscriber class; the catalog gave a target with that FQN which is no subscriber.',
          fix: `@Fqn('${fqn}')\n@Subscriber()\nexport class ReportSubscriber { @OnChannel('caches.entry-changed') async changed(data: EntryChangedDto) { ... } }`,
        },
      );
    }
    if (declared.isRecorded) {
      // The class keeps the declaration: compared with its record, a stale one is a warning.
      lazyRecords.verify(fqn, this._recordDataOf(cls));
    } else {
      this._checkLazyClass(cls, fqn);
    }
    const plans = new Map<string, HandlerPlan>();
    for (const { plan, channels } of this._compile(cls, declared.compile)) {
      for (const target of channels) {
        plans.set(messagingPolicyTool.nameOf(target), plan);
      }
    }
    if (declared.isRecorded) {
      return plans;
    }
    const channels = declared.options.channels.map((t) => messagingPolicyTool.nameOf(t));
    const unhandled = channels.filter((c) => !plans.has(c));
    const undeclared = [...plans.keys()].filter((c) => !channels.includes(c));
    if (unhandled.length > 0 || undeclared.length > 0) {
      throw new DeveloperError(
        'leyyo.pubsub.lazy-channels-mismatch',
        `The channels of the lazy subscriber ${fqn} differ from the @OnChannel methods of its class`,
        {
          subscriber: fqn,
          unhandled,
          undeclared,
          hint: 'A lazy subscriber subscribes at start to the channels of subscribers.lazy, before its class is loaded; each of them needs an @OnChannel method, and a method of another channel would never get a message.',
          fix: `Declare exactly the channels of its @OnChannel methods: subscribers.lazy('${fqn}', { channels: [...] }).`,
        },
      );
    }
    return plans;
  }

  /**
   * A lazy subscriber from the record of its `@Lazy()` class: the options of its `@Subscriber` and
   * the channels of its `@OnChannel` methods, as `leyyo extract` read them (with the checks of
   * `@OnChannel`).
   * @throws {DeveloperError} `leyyo.pubsub.no-channels` for a record without a channel.
   */
  private _fromRecord(record: LazyRecord): LazySubscriber {
    // The record holds what the decorators were given; the area knows its shape.
    const data = record.data as Partial<LazyHostData>;
    const channels = (data.methods ?? []).flatMap((m) =>
      onChannelDef.resolveOptions(m.args as readonly MessagingTarget[]),
    );
    if (channels.length === 0) {
      throw new DeveloperError(
        'leyyo.pubsub.no-channels',
        `The record of the lazy subscriber ${record.fqn} has no channel`,
        {
          subscriber: record.fqn,
          file: record.file,
          hint: 'A lazy subscriber subscribes at start to the channels of the @OnChannel methods its record lists, before its class is loaded; with none it would never run.',
          fix: 'Give the class an @OnChannel method and run leyyo extract; never edit src/leyyo/gen/lazy.ts by hand.',
        },
      );
    }
    return {
      options: { ...(data.options as SubscriberOptions | undefined), channels },
      host: this._lazyHost(record.fqn),
      isRecorded: true,
      compile: {},
      // The core registers an isolated record only with its URL.
      ...(record.isolated === true && record.url !== undefined
        ? { isolated: { fqn: record.fqn, url: record.url } }
        : {}),
    };
  }

  /**
   * The declaration of a subscriber class in the shape of its record, so `lazyRecords.verify`
   * compares the two: built by `lazyRecords.hostDataOf`, in the order of `leyyo extract`.
   */
  private _recordDataOf(cls: AnyClass): LazyHostData {
    return lazyRecords.hostDataOf(cls, { host: subscriberDef, method: onChannelDef });
  }

  /**
   * A lazy subscriber's class declares nothing on `@Subscriber`: the declaration is
   * `subscribers.lazy` (one source).
   * @throws {DeveloperError} `leyyo.pubsub.lazy-declared-twice`.
   */
  private _checkLazyClass(cls: AnyClass, fqn: string): void {
    const declared = this._classOptions(cls);
    if (declared === undefined || Object.keys(declared).length === 0) {
      return;
    }
    throw new DeveloperError(
      'leyyo.pubsub.lazy-declared-twice',
      `The lazy subscriber ${fqn} declares ${Object.keys(declared).join(', ')} on its class too`,
      {
        subscriber: fqn,
        options: Object.keys(declared),
        hint: 'A lazy subscriber has one declaration, subscribers.lazy(entry, options), read at start without importing the class; options on @Subscriber would be a second source, unknown until it is loaded.',
        fix: `Move the options into subscribers.lazy('${fqn}', { ... }) and leave @Subscriber() on the class without them.`,
      },
    );
  }

  /** The options `@Subscriber` gives a class; `undefined` without any. */
  private _classOptions(cls: AnyClass): SubscriberOptions | undefined {
    const [host] = registry.decoratorsOf(cls, { def: subscriberDef });
    return host?.options as SubscriberOptions | undefined;
  }

  /**
   * Compiles the `@OnChannel` methods of a subscriber class: the plan of each method with its
   * channels.
   * @throws {DeveloperError} `leyyo.pubsub.duplicate-channel`, and the checks of `compileHandler`.
   */
  private _compile(
    cls: AnyClass,
    compile: CompileOptions,
  ): { plan: HandlerPlan; channels: readonly MessagingTarget[] }[] {
    const owners = new Map<string, string>();
    const methods: { plan: HandlerPlan; channels: readonly MessagingTarget[] }[] = [];
    for (const entry of registry.decoratorsOf(cls, { def: onChannelDef })) {
      const member = entry.member ?? '';
      const channels = entry.options as readonly MessagingTarget[];
      for (const target of channels) {
        const channel = messagingPolicyTool.nameOf(target);
        const other = owners.get(channel);
        if (other !== undefined) {
          throw new DeveloperError(
            'leyyo.pubsub.duplicate-channel',
            `${channel} is handled by both ${cls.name}.${other} and ${cls.name}.${member}`,
            {
              channel,
              targets: [other, member],
              hint: 'Each channel of a subscriber has one handler; two would handle every message twice.',
              fix: `Keep "${channel}" on one of ${cls.name}.${other} and ${cls.name}.${member}, or move one method to another @Subscriber class.`,
            },
          );
        }
        owners.set(channel, member);
      }
      methods.push({
        plan: compileHandler(cls, member, { ...compile, joinScope: true }),
        channels,
      });
    }
    return methods;
  }

  /**
   * Subscribes the methods of a prepared class; a method of an optional connection that is down
   * waits for it. Another failure stops the methods of the class subscribed so far.
   */
  private async _subscribe(
    prepared: PreparedSubscriber,
    activationOutcome?: Promise<boolean>,
  ): Promise<MountedSubscriber[]> {
    const pubsub = pubsubs.get(prepared.connection);
    const connection = connections.find('pubsub', pubsub.name);
    const subscriptions: MountedSubscriber[] = [];
    try {
      for (const method of prepared.methods) {
        const entry =
          activationOutcome === undefined
            ? method
            : {
                ...method,
                options: { ...method.options, activationOutcome },
              };
        // An optional connection that is down: the method subscribes once it is back.
        if (connection !== undefined && !connection.isRequired && !connection.isUp) {
          this._waiting.push(entry);
          continue;
        }
        try {
          subscriptions.push({
            connection: pubsub.name,
            subscription: await pubsub.subscribe(entry.options),
            mode: entry.options.mode ?? 'pull',
          });
        } catch (e) {
          if (!this._isDown(pubsub.name, e)) {
            throw e;
          }
          this._waiting.push(entry);
        }
      }
    } catch (e) {
      await Promise.allSettled(subscriptions.map((m) => m.subscription.stop()));
      throw e;
    }
    return subscriptions;
  }

  /**
   * Handles a message of an isolated subscriber in a worker thread of its own (`isolated.run`
   * through the invoker `leyyo.pubsub.message`), in the event context the connection opened, which
   * the worker thread takes over: the message's signal (its timeout, the stop of its subscriber)
   * aborts it. Its error is revived as its class and thrown, so the connection logs the message as
   * failed and drops it, as for a handler on this thread.
   */
  private async _runIsolated(
    target: IsolatedTarget,
    channel: string,
    message: PubsubMessage,
  ): Promise<void> {
    const carried: IsolatedMessage = {
      channel: message.channel,
      data: message.data,
      dataVersion: message.dataVersion,
      headers: message.headers,
    };
    // Only the timeout ends the call; a stop is told to the worker thread, whose
    // method may finish early, as one that is loaded here (common-t2228).
    const cut = callSignal.signal;
    await isolated.run(target, channel, [carried], {
      invoker: MESSAGE_INVOKER,
      ...(cut === undefined
        ? { signal: message.signal }
        : { signal: cut, stopSignal: message.signal }),
    });
  }

  /**
   * In the worker thread of an isolated subscriber: compiles the `@OnChannel` method of `channel`
   * (the channel or pattern it subscribed) of the class and handles the message, as the main
   * thread handles a message of a subscriber it loaded.
   * @throws {DeveloperError} `leyyo.pubsub.lazy-not-a-subscriber`,
   * `leyyo.pubsub.lazy-channels-mismatch`; the error of the handler.
   */
  async runIsolated(cls: AnyClass, channel: string, carried: IsolatedMessage): Promise<void> {
    const fqn = nameOf(cls);
    if (!registry.has(cls, subscriberDef)) {
      throw new DeveloperError(
        'leyyo.pubsub.lazy-not-a-subscriber',
        `The isolated subscriber ${fqn} is not a class of @Subscriber`,
        {
          subscriber: fqn,
          hint: 'The record of an isolated subscriber names its class by FQN; the worker thread loaded a class with that FQN which is no subscriber.',
          fix: `@Fqn('${fqn}')\n@Lazy()\n@Isolated()\n@Subscriber()\nexport class ReportSubscriber { @OnChannel('reports.report-requested') async build(data: ReportDto) { ... } }`,
        },
      );
    }
    const entry = registry
      .decoratorsOf(cls, { def: onChannelDef })
      .find((e) =>
        (e.options as readonly MessagingTarget[]).some(
          (t) => messagingPolicyTool.nameOf(t) === channel,
        ),
      );
    if (entry === undefined) {
      throw new DeveloperError(
        'leyyo.pubsub.lazy-channels-mismatch',
        `The class of the isolated subscriber ${fqn} handles no ${channel}`,
        {
          subscriber: fqn,
          channel,
          hint: 'The subscriber subscribed at start to the channels of its record; its class has no @OnChannel method of this one, so leyyo extract was not run after the class changed.',
          fix: 'Run leyyo extract (npm run dev keeps it fresh) and start again.',
        },
      );
    }
    const plan = compileHandler(cls, entry.member ?? '', { joinScope: true });
    // The deadline of a call does not cross to the worker with its context; the message's own
    // header gives it again, so the calls the handler makes send the time left on.
    callDeadline.fromMessage(carried.headers);
    await this._handle(plan, {
      ...carried,
      signal: isolated.signal ?? new AbortController().signal,
    });
  }

  /** Runs the method; an error result is thrown, so the connection logs it. */
  private async _handle(plan: HandlerPlan, message: PubsubMessage): Promise<void> {
    // The plan joins the event context the connection opened, with its correlation id and
    // messaging fields; the message itself stays in the handler context (ctx.6.2).
    // Read before the plan makes its own context the source: the time limit of the message.
    const cut = callSignal.signal;
    const result = await plan.invoke(message.data, (ctx) => {
      if (cut !== undefined) {
        ctx.$leyyo.follow(cut);
      }
      ctx.setLocal(CHANNEL_MESSAGE, message);
    });
    if (!result.ok) {
      throw result.error;
    }
  }
}

const subscribersImpl = new SubscriberPoolImpl();
/** The subscribers of the process. */
export const subscribers: SubscriberPool = subscribersImpl;

// The worker thread of an isolated subscriber imports this package with the class (its
// `@Subscriber`), so the invoker that handles its messages is there.
isolated.$leyyo.defineInvoker(MESSAGE_INVOKER, (cls, channel, args) =>
  subscribersImpl.runIsolated(cls, channel, args[0] as IsolatedMessage),
);

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.pubsub.subscribers', () => {
  subscribers.$testReset();
});
