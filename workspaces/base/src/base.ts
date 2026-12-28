import { AsyncLocalStorage } from 'node:async_hooks';
import { isDeepStrictEqual } from 'node:util';
import {
  callSignal,
  asl,
  callDeadline,
  callHandler,
  BaseError,
  config,
  type ConnectionDirection,
  connections,
  correlation,
  DeveloperError,
  getFqn,
  HandlerTimeoutError,
  headerAliases,
  type HookSet,
  logger,
  messaging,
  messagingCommandTool,
  type MessagingEndpointInput,
  messagingHookTool,
  type MessagingPolicy,
  messagingPolicyTool,
  type MessagingReaderCommand,
  type MessagingTarget,
  propagation,
  sourceHookTool,
  sourceSettings,
  type SourceSettings,
  timeLimits,
  tracing,
} from '@leyyo/core';
import { retryTool } from '@leyyo/util-retry';
import { ChannelCache } from './channel-cache.ts';
import { PubsubConfig } from './config/pubsub.config.ts';
import type { DeliveryMode } from './delivery-mode.ts';
import type { PubsubConnectionScope } from './pubsub-connection-scope.ts';
import type { PubsubAuthenticationError } from './errors/pubsub-authentication.error.ts';
import type { PubsubQuotaError } from './errors/pubsub-quota.error.ts';
import { PubsubTimeoutError } from './errors/pubsub-timeout.error.ts';
import { PubsubUnavailableError } from './errors/pubsub-unavailable.error.ts';
import { pubsubHooks, type PubsubHook } from './hooks.ts';
import { type IterateOptions, type PubsubIterator, PubsubIteratorImpl } from './iterator.ts';
import { pubsubMetrics, type ReceiveResult } from './metrics.ts';
import { pubsubRelay } from './relay.ts';
import type { SubscriberStatus } from './subscriber-status.ts';
import { FQN } from './leyyo/namespace.ts';

/** The options every pub/sub driver's options extend. */
export interface PubsubOptions {
  /**
   * A first segment written before every channel on the wire (`prod` → `prod.orders.order-created`),
   * so several environments or applications can share one server. Kebab-case; none by default.
   */
  readonly channelPrefix?: string | undefined;
  /**
   * Whether a subscriber takes the context fields of a message's W3C `baggage` header (the fields
   * marked `propagate`, `propagation` of `@leyyo/core`). The connection's own setting wins;
   * without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by default), so whoever
   * can publish cannot set them. Turn it on only for a server inside the platform, where every publisher is a
   * service of it. The connection writes the header when it publishes either way.
   */
  readonly isBaggageTrusted?: boolean | undefined;
  /**
   * How many received messages a subscriber holds while its handler works on an earlier one; 1000
   * by default (1 to 100000). One more is dropped, counted as `dropped` (at most once), so a slow
   * handler never fills the memory.
   */
  readonly maxPending?: number | undefined;
  /**
   * How long a stop (of a subscriber, or of every one at close) waits for the messages it holds, in
   * milliseconds; 10000 by default (0 to 600000). Those not handled by then are dropped.
   */
  readonly stopTimeoutMs?: number | undefined;
  /**
   * How long a handler may take with one message, in milliseconds; 60000 by default (1 to
   * 3600000). When it passes, the message's `signal` is aborted with `HandlerTimeoutError` of
   * `@leyyo/core`, and the subscriber waits up to `handlerGraceMs` for the handler to end before it
   * takes the next message, so one hung handler never blocks a subscriber for good. A handler still
   * running then is logged as an error and left behind; it runs next to the following messages.
   * A promise cannot be cancelled: a handler must honour its signal.
   */
  readonly handlerTimeoutMs?: number | undefined;
  /**
   * How long the subscriber waits, after a handler timed out and its signal was aborted, for it to
   * end, in milliseconds (0 to 600000); 5 % of `handlerTimeoutMs` by default, at least 1000 (the
   * same rule in every messaging area of Leyyo).
   */
  readonly handlerGraceMs?: number | undefined;
  /**
   * The longest one call of the connection may take, in milliseconds (0 to 3600000): connecting, a
   * publish, starting or resuming a subscriber, a health check (`dsr.10.3`). 120000 by default: a
   * ceiling that only ends a call that would wait forever, never a slow one; `0` turns it off. A
   * call past it fails with `PubsubTimeoutError` (504), which never marks the connection down (a
   * health check past it is `PubsubUnavailableError`); a listener that starts later is stopped.
   * The library's own timeouts (`.native(...)`) still apply within it.
   */
  readonly callTimeoutMs?: number | undefined;
  /**
   * The most channels the connection keeps a marker for, one per channel it published to (1 to
   * 1000000); 1000 by default. Past it the least recently used one is dropped, with a warning the
   * first time, and made again on its next publish (`prd.6.1`).
   */
  readonly maxChannels?: number | undefined;
  /**
   * Whether the connection opens at start also without subscribers. Off by default (on for the
   * memory driver): a connection with a subscriber opens at start, one without opens on its first
   * publish (or other call), so its library is loaded and its connection made only then, and a
   * wrong secret shows there. Its config is still read and checked at start. `PUBSUB_EAGER` wins
   * over it.
   */
  readonly eager?: boolean | undefined;
  /**
   * Whether its subscribers subscribe at start; on by default. Off, they are held back (logged
   * once, shown in the health check) until `subscribers.start(...)`: one image runs web pods
   * without subscribers and worker pods with them. `PUBSUB_LISTENERS` wins over it.
   */
  readonly listeners?: boolean | undefined;
  /**
   * How long the client of the connection lives: `process` (default), one client for the process;
   * `request`, one client per request, only on a driver that runs per request
   * (`connectionScopes`), else a developer error (`leyyo.pubsub.unsupported-scope`). Given in code
   * only: no driver config reads it, as it follows the runtime, not the deployment.
   */
  readonly connectionScope?: PubsubConnectionScope | undefined;
}

/** The numbers of the options, with the smallest and the largest value each takes. */
const LIMITED_OPTIONS = {
  maxPending: [1, 100_000],
  stopTimeoutMs: [0, 600_000],
  handlerTimeoutMs: [1, 3_600_000],
  handlerGraceMs: [0, 600_000],
  callTimeoutMs: [0, 3_600_000],
  maxChannels: [1, 1_000_000],
} as const;

/** The longest a call of the connection takes without `callTimeoutMs`. */
const CALL_TIMEOUT_MS = 120_000;
/**
 * How long an open its callers gave up may still end by itself (a slow server); after it, or after
 * `callTimeoutMs` when that is shorter, the next `connect` leaves it and opens anew.
 */
const LATE_OPEN_MS = 50_000;

/** The waits between the tries of a resume that failed: 1 s doubled up to 30 s, spread by ±20 %. */
const RESUME_RETRY = { times: 0, delayMs: 1000, maxDelayMs: 30_000, jitter: 0.2 } as const;

/** The most declared channels a connection keeps for a late hook, as the endpoint memory of core. */
const MAX_DECLARED = 10_000;
/** The most channels a connection keeps a marker for without `maxChannels`. */
const MAX_CHANNELS = 1000;

/** The scopes of a driver that opens one client for the process. */
const PROCESS_SCOPE: readonly PubsubConnectionScope[] = Object.freeze(['process']);

/** What `bounded` races a call with. */
const LATE = Symbol('late');

/** What the event context of a message answers when its handler failed (`_handle`). */
const FAILED = Symbol('failed');
/** The outcome of a message its subscriber came to after its deadline: not run. */
const EXPIRED = Symbol('expired');

/** A connection of another repo's driver that a pub/sub driver builds on (`dsr.5`). */
export interface PubsubRoot {
  readonly name: string;
  readonly $leyyo: { options(): object; readonly library: unknown };
}

/** The name of a pub/sub connection created without one. */
export const PUBSUB_DEFAULT_NAME = 'main';

/**
 * Where a connection takes its settings from, given by its setup: the options themselves, or the
 * config section to read them from at bootstrap (`SourceSettings` of `@leyyo/core`).
 */
export type PubsubSettings<O extends object, C extends object> = SourceSettings<O, C>;

/**
 * What only the packages of leyyo use of a connection (`nam.1.6`).
 * @internal
 */
export interface PubsubBaseLeyyo<O> {
  /** The options of the connection, read from its config on the first call (after the load). */
  options(): O;
  /** What `.native(...)` gave the driver; `undefined` without it. */
  readonly library: unknown;
  /**
   * Whether the connection opens at start also without subscribers: `PUBSUB_EAGER`, else its own
   * `eager`. Reads its options (after the config load).
   * @throws {DeveloperError} `leyyo.pubsub.eager-request` for `PUBSUB_EAGER=true` on a connection
   * of the request scope.
   */
  isEager(): boolean;
  /**
   * Whether its subscribers subscribe at start: `PUBSUB_LISTENERS`, else its own `listeners`.
   * Reads its options (after the config load).
   */
  isListening(): boolean;
  /** Pauses the subscribers the command of the hub names (`docs/hooks.md` 7.4 of leyyo/common-mono). */
  /**
   * The endpoints the connection has now, as they were given to the hooks: those of its living
   * subscribers and the writers it declared (`declare`); none while it is closed. The pool gives
   * them to `messagingHookTool.registerSource`, for a hook attached after they were declared.
   */
  endpoints(): MessagingEndpointInput[];
  pauseReaders(command: MessagingReaderCommand): Promise<void>;
  /** Resumes the subscribers the command names that no other pause holds. */
  resumeReaders(command: MessagingReaderCommand): Promise<void>;
}

/** A message to publish. */
export interface PublishInput<D = unknown> {
  /** The payload; sent as JSON. */
  readonly data: D;
  /**
   * The version of the payload's shape; 1 by default. A breaking change raises it on the same
   * channel; only one that subscribers cannot read side by side moves to a channel ending in `v2`,
   * `v3`, ... (`nam.9.2`).
   */
  readonly dataVersion?: number;
  /** Own headers; the names of `RESERVED_HEADERS` are written by the connection. */
  readonly headers?: Readonly<Record<string, string>>;
  /**
   * The time after which the message is not handled anymore, a `Date` or epoch milliseconds; none
   * by default. It travels in the message's `Deadline` header (`callDeadline.toMessage` of
   * `@leyyo/core`, ISO 8601 in UTC). A subscriber that comes to the message later (it waited
   * behind a slow handler, or a platform pushed it late) does not run it: the message is dropped,
   * as every message pub/sub gives up on, with a warning and a count of its own. A message in time
   * runs with the time left as the deadline of its call (`callDeadline.remainingMs`,
   * `callDeadline.signal`), so the calls it makes send it on. Given per publish, never taken from
   * the deadline of the call that publishes: a signal sent by a request is meant to outlive it.
   * @see ISO 8601
   */
  readonly deadline?: Date | number;
}

/** A received message. */
export interface PubsubMessage<D = unknown> {
  /** The channel it was published to, without the prefix of the connection. */
  readonly channel: string;
  readonly data: D;
  readonly dataVersion: number;
  readonly headers: Readonly<Record<string, string>>;
  /**
   * Aborted, with `HandlerTimeoutError`, when the handler runs longer than `handlerTimeoutMs`, and
   * with `PubsubUnavailableError` (`op: 'stop'`) when its subscription stops or the connection
   * closes (not when its own handler stops it). Pass it to the calls the handler makes or check it
   * between steps, and stop when it is aborted.
   *
   * The calls the handler makes without a signal follow another one (`callSignal`, `ctx.signal` of
   * a subscriber): aborted at the timeout, never by a stop.
   */
  readonly signal: AbortSignal;
}

/** A subscriber: the channels and what it does with each message. */
export interface SubscribeOptions<D = unknown> {
  /** Cancels subscription setup, without closing the shared connection. */
  readonly signal?: AbortSignal;
  /** Serve outcome. At-most-once messages received before successful activation are dropped. */
  readonly activationOutcome?: Promise<boolean>;
  /**
   * Channels, or patterns where `*` stands for one segment (`orders.*`). A channel matched by two
   * entries of one subscription comes twice. Each may be given by its policy (`MessagingPolicy` of
   * `@leyyo/core`; for a pattern its `target` is the pattern); a service outside a policy's readers
   * is refused.
   */
  readonly channels: MessagingTarget | readonly MessagingTarget[];
  /** Why the subscriber is there, in a few words; it goes to the central application with it. */
  readonly reason?: string;
  /**
   * How the subscriber takes its messages: `pull` (the default) listens on the server through the
   * driver; `push` never listens, and a platform that receives the messages hands them in with
   * `deliver` (`docs/edge.md` E10 of leyyo/common-mono).
   */
  readonly mode?: DeliveryMode;
  /**
   * Runs for each message in a context of its own, with the message's correlation id. Messages of
   * one subscription are handled one after the other, in the order they came; a failure is logged
   * and the message is dropped. One that takes longer than `handlerTimeoutMs` has its
   * `message.signal` aborted; the next message waits for it at most `handlerGraceMs` more.
   */
  readonly handler: (message: PubsubMessage<D>) => Promise<void>;
}

/** A running subscriber. */
export interface Subscription {
  /** The channels and patterns, by their names. */
  readonly channels: readonly string[];
  /**
   * Stops receiving, aborts the signals of its handlers, then waits for the messages already
   * received (at most `stopTimeoutMs`). Called from its own handler it aborts nothing and
   * does not wait for them (they wait for that handler): the messages held are still handled after
   * the handler.
   */
  stop(): Promise<void>;
}

/** A message as the driver sends and receives it. */
export interface WireMessage {
  readonly value: string;
  readonly headers: Readonly<Record<string, string>>;
  /** The id the system gives a received message, if any; `messaging.messageId`. */
  readonly messageId?: string;
  /**
   * Writes the call fields only the driver has into the context of a received message; the base
   * runs it in that context, after `messaging`.
   */
  readonly writeCallFields?: () => void;
}

/** What the driver needs to start listening. */
export interface WireListenOptions {
  /** Cancels native listener setup. A late listener is stopped by the base. */
  readonly signal?: AbortSignal;
  /** Exact channels, with the prefix. */
  readonly channels: readonly string[];
  /** Patterns, with the prefix; `*` stands for one segment. */
  readonly patterns: readonly string[];
  /** Takes a received message with the channel it was published to. */
  readonly onMessage: (channel: string, message: WireMessage) => void;
}

/** A listener of the driver. */
export interface WireListener {
  stop(): Promise<void>;
  /**
   * Whether the listener still takes messages: `false` while its subscriptions on the server are
   * lost and the driver has not restored them (the connection or the listening client broke), or
   * once it ended by itself. Read at every health check, so it reads state only. Left out by a
   * driver whose listeners never stop taking messages on their own.
   */
  isRunning?(): boolean;
}

/** How a subscriber of the pod is doing: an entry of `PubsubBase.subscribers()`. */
export interface PubsubSubscriberState {
  /** Its channels and patterns, as given. */
  readonly channels: readonly string[];
  readonly status: SubscriberStatus;
  /** The messages its handler runs now: 0 or 1, as it handles them one after the other. */
  readonly handling: number;
}

/**
 * How a message handed in by `PubsubBase.deliver` ended: as the subscribers' `ReceiveResult`
 * (the worst of them when several took it: `failed`, then `invalid`, then `dropped`; a message
 * an iterator holds is `ok`), or `unmatched` when no push subscriber listens on its channel.
 */
export type DeliverResult = ReceiveResult | 'unmatched';

/** The order `deliver` picks the worst result of the subscribers by. */
const DELIVER_RANK: Readonly<Record<DeliverResult, number>> = {
  unmatched: 0,
  ok: 1,
  dropped: 2,
  invalid: 3,
  failed: 4,
};

/** The listener of a push subscriber: nothing listens, so nothing stops. */
const PUSHED: WireListener = Object.freeze({ stop: () => Promise.resolve() });

/** Headers the connection writes itself. */
export const RESERVED_HEADERS: readonly string[] = Object.freeze([
  correlation.eventHeader,
  'data-version',
  'content-type',
  callDeadline.messageHeader.toLowerCase(),
]);

const NAME = /^[a-z][a-z0-9]*(-[a-z0-9]+)*$/;
const SEGMENT = '[a-z0-9]+(-[a-z0-9]+)*';
const CHANNEL = new RegExp(`^${SEGMENT}(\\.${SEGMENT})+$`);
const PATTERN = new RegExp(`^(${SEGMENT}|\\*)(\\.(${SEGMENT}|\\*))+$`);

/** The error classes a driver maps an error of its library to (`PubsubBase.errorClassOf`). */
export type PubsubErrorClass =
  | typeof PubsubUnavailableError
  | typeof PubsubQuotaError
  | typeof PubsubTimeoutError
  | typeof PubsubAuthenticationError;

const log = logger.named(FQN.of('PubsubBase'));

/**
 * The values of options as plain data, to compare them: no class, no `undefined` field and no
 * empty object, so options given in code and a config with the same values are equal.
 */
const plain = (value: unknown): unknown => {
  if (Array.isArray(value)) {
    return value.map(plain);
  }
  if (typeof value !== 'object' || value === null) {
    return value;
  }
  const out: Record<string, unknown> = {};
  for (const [key, field] of Object.entries(value)) {
    const inner = plain(field);
    const isEmpty = typeof inner === 'object' && inner !== null && Object.keys(inner).length === 0;
    if (inner !== undefined && !isEmpty) {
      out[key] = inner;
    }
  }
  return out;
};

interface Running {
  /** Set once the driver listens; messages may come before. `undefined` while paused. */
  listener: WireListener | undefined;
  chain: Promise<void>;
  /** The messages in `chain` not handled yet. */
  pending: number;
  /** Set when a stop gave up waiting: the messages still held are dropped. */
  isDropping: boolean;
  /** Set while it drops messages over `maxPending`, so the warning is logged once per overflow. */
  isOverflowing: boolean;
  /** The endpoints of the subscription, one per channel or pattern; the hub names them. */
  readonly endpoints: readonly MessagingEndpointInput[];
  /** Whether it listens through the driver (`pull`) or takes what `deliver` hands in (`push`). */
  readonly mode: DeliveryMode;
  /**
   * Takes a received message by its channel (without the prefix) into the chain; answers how it
   * ended once it was handled (at once when it is not the subscription's or is dropped).
   */
  readonly accept: (channel: string, wire: WireMessage) => Promise<DeliverResult>;
  /** Starts listening, at subscribe and again on a resume. */
  readonly start: () => Promise<WireListener>;
  /** Whether a command of the hub paused it. */
  isPaused: boolean;
  /** Whether a start of its listener is under way (at subscribe or on a resume). */
  isStarting: boolean;
  /** Its channels and patterns, as given. */
  readonly channels: readonly string[];
  /** The message its chain waits for now, while its handler runs within the time limit. */
  turn: Turn | undefined;
  /** Ends the tries in the background after a resume that failed (`_retryResume`). */
  resuming?: AbortController | undefined;
  /** Told when it stops or its connection closes: ends the iterator reading it (`iterate`). */
  readonly onEnd?: (() => void) | undefined;
  /**
   * Aborted when it stops or its connection closes (not from its own handler): the signals of its
   * handlers abort with `PubsubUnavailableError` (`op: 'stop'`), the one running and those after.
   */
  readonly stopping: AbortController;
}

/**
 * What a subscriber's handler is inside the base: an iterator's answers its `IteratorOutcome`
 * (`held`, `dropped`), a subscriber's nothing.
 */
type InnerHandler<D> = (message: PubsubMessage<D>, subscribed: string) => Promise<unknown>;

/** One message of a subscriber being handled: what its handler's calls run inside. */
interface Turn {
  readonly running: Running;
}

/**
 * A named connection to a pub/sub system: every subscriber receives every message published while
 * it listens, at most once, and nothing is kept for later. Drivers extend it and implement the
 * protected methods; the base checks channels, writes the headers and runs every message in a
 * context of its own. For work that must not be lost, use a broker.
 */
export abstract class PubsubBase<
  N = unknown,
  O extends PubsubOptions = PubsubOptions,
  C extends object = O,
> {
  /**
   * The setup of the connection `main`, configured: `{Driver}.configure({ ... })`. The steps after
   * it (`.native(...)`, `.hook(...)`) chain; `.attach()` is optional: it builds the connection there
   * and returns it, else the connection is built when the application starts.
   */
  static configure<S extends { configure(value: never): S }>(
    this: { create(name?: string): S },
    value: Parameters<S['configure']>[0],
  ): S {
    return this.create().configure(value);
  }

  /** The setup of a connection with a name, configured next: `{Driver}.named('reports').configure({ ... })`. */
  static named<S extends { configure(value: never): S }>(
    this: { create(name?: string): S },
    name: string,
  ): Pick<S, 'configure'> {
    const setup = this.create(name);
    return { configure: (value) => setup.configure(value) };
  }

  /**
   * What the driver does with its server: `mixed` for a pub/sub connection (it publishes and
   * subscribes). A driver that only publishes says `outbound`; a subscriber mounted on it is a
   * developer error at start. Read by `PubsubHost` to decide when the connection opens
   * (`connections.start` of `@leyyo/core`).
   */
  static direction: ConnectionDirection = 'mixed';

  /**
   * Whether a connection of the driver opens at start when neither its own `eager` (option or
   * key) nor the area's `_EAGER` key says: off, so it opens on its first use. A memory driver
   * says `true`: it loads no library and opens nothing real, so its `native` reads right after
   * the start; `eager: false` still makes it open on its first use.
   */
  static defaultEager = false;

  /** The name of the connection, unique among the pub/sub connections of the process. */
  readonly name: string;
  /** The driver, e.g. `redis`. */
  readonly tech: string;
  private readonly _pubsubSettings: PubsubSettings<O, C>;
  private readonly _pubsubLibrary: unknown;
  private readonly _pubsubHooks: HookSet<PubsubHook> | undefined;
  private _pubsubResolved: O | undefined;
  private _pubsubLeyyo: PubsubBaseLeyyo<O> | undefined;
  private readonly _running = new Set<Running>();
  /** The message whose handler makes a call: a subscriber that stops itself never waits for itself. */
  private readonly _turns = new AsyncLocalStorage<Turn>();
  private _pubsubOpenedAt: number | undefined;
  /** Set by `close`, cleared by the next open: a closed connection gives no endpoint. */
  private _pubsubIsClosed = false;
  private _pubsubShared: { readonly area: string; readonly name: string } | undefined;
  /** The publisher sides of the channels published to (`_writerOf`), `maxChannels` of them. */
  private readonly _pubsubWriters: ChannelCache<() => void>;
  /**
   * The channels `declare` named, with their policies, for a hook attached later; apart from the
   * markers, so writing to many other channels never drops one. At most `MAX_DECLARED`.
   */
  private readonly _pubsubDeclared = new Map<string, MessagingPolicy | undefined>();
  /** The open under way, shared by the callers of `connect` meanwhile. */
  private _pubsubOpening: Promise<void> | undefined;
  private _pubsubOpenAbort: AbortController | undefined;
  /** When the first caller gave up the open under way; it may end later or never. */
  private _pubsubOpenGivenUpAt: number | undefined;
  /** Grows with every close: an open that ends after a close closes again. */
  private _pubsubEpoch = 0;

  /**
   * Takes the driver, the name, where the settings come from, what `.native(...)` gave and the
   * connection's own hooks (`.hook(...)` of its setup). Options given in code are checked here; a
   * config when it is read.
   * @throws {DeveloperError} `leyyo.pubsub.invalid-name`, `leyyo.pubsub.invalid-prefix`,
   * `leyyo.pubsub.unsupported-scope`.
   */
  protected constructor(
    tech: string,
    name: string | undefined,
    settings: PubsubSettings<O, C>,
    library?: unknown,
    hooks?: HookSet<PubsubHook>,
  ) {
    const given = name ?? PUBSUB_DEFAULT_NAME;
    if (!NAME.test(given)) {
      throw new DeveloperError('leyyo.pubsub.invalid-name', 'A pub/sub name is kebab-case', {
        name: given,
        hint: 'A pub/sub name is a lookup key (pubsubs.get(name)), a config prefix part and a metric label; kebab-case keeps it one form everywhere.',
        fix: `Give the setup a kebab-case name: ${this.constructor.name}.named('cache-events').configure(...), or ${this.constructor.name}.configure(...) for main.`,
      });
    }
    this.tech = tech;
    this.name = given;
    this._pubsubWriters = new ChannelCache(
      { pubsub: given, cache: 'writer markers' },
      () => this.resolved().maxChannels ?? MAX_CHANNELS,
    );
    this._pubsubSettings = settings;
    this._pubsubLibrary = library;
    this._pubsubHooks = hooks;
    if ('options' in settings) {
      this._checkOptions(settings.options);
      this._checkScope(settings.options);
    }
  }

  /**
   * The view of the connection for the packages of leyyo.
   * @internal
   */
  get $leyyo(): PubsubBaseLeyyo<O> {
    this._pubsubLeyyo ??= {
      options: () => this.resolved(),
      isEager: () => this._isEager(),
      isListening: () => this._areaSettings()?.listeners ?? this.resolved().listeners !== false,
      library: this._pubsubLibrary,
      endpoints: () => this._pubsubEndpoints(),
      pauseReaders: (command) => this._pauseReaders(command),
      resumeReaders: (command) => this._resumeReaders(command),
    };
    return this._pubsubLeyyo;
  }

  /**
   * The options, resolved once: those given in code, or the values of the config, read after the
   * config is loaded. Drivers read them when they connect.
   * @throws {ConfigLoadError}, {DeveloperError} `leyyo.core.config.wrong-config`,
   * `leyyo.pubsub.invalid-prefix`, `leyyo.pubsub.unsupported-scope`.
   */
  protected resolved(): O {
    if (this._pubsubResolved === undefined) {
      const read = sourceSettings.read(this._pubsubSettings, { area: 'pubsub', name: this.name });
      const options = 'options' in read ? read.options : this.toOptions(read.config);
      this._checkOptions(options);
      if (!('options' in read)) {
        // Options in code were checked at attach; a driver may turn the config's values.
        this._checkScope(options);
      }
      this._pubsubResolved = options;
    }
    return this._pubsubResolved;
  }

  /**
   * The options of a config: the config itself by default, since the config class implements the
   * options interface (`C` = `O`). A driver whose config differs (`dsr.3.5`) turns it here.
   */
  protected toOptions(values: C): O {
    return values as unknown as O;
  }

  /**
   * Refuses a `connectionScope` the driver does not run, and `eager: true` (option or driver key)
   * with `request`.
   * @throws {DeveloperError} `leyyo.pubsub.unsupported-scope`, `leyyo.pubsub.eager-request`.
   */
  private _checkScope(options: O): void {
    const scope = this._scopeOf(options);
    if (this.connectionScopes.includes(scope)) {
      if (scope === 'request' && options.eager === true) {
        this._refuseEagerRequest('eager');
      }
      return;
    }
    const driver = this.constructor.name;
    throw new DeveloperError(
      'leyyo.pubsub.unsupported-scope',
      `${driver} (${this.name}) does not run with the connection scope ${scope}`,
      {
        connection: this.name,
        driver: this.tech,
        scope,
        scopes: [...this.connectionScopes],
        hint: 'A client per request is for runtimes that forbid reusing a socket across requests (Cloudflare Workers); the drivers of Node.js open one client for the process.',
        fix: `Leave connectionScope out of the options of ${driver} (process), or use a driver that runs per request.`,
      },
    );
  }

  /**
   * Refuses opening a request-scoped connection at start: it has no request to belong to.
   * @throws {DeveloperError} `leyyo.pubsub.eager-request`.
   */
  private _refuseEagerRequest(source: 'eager' | 'PUBSUB_EAGER'): never {
    const driver = this.constructor.name;
    throw new DeveloperError(
      'leyyo.pubsub.eager-request',
      `${driver} (${this.name}) opens a client per request, so it cannot open at start`,
      {
        connection: this.name,
        driver: this.tech,
        source,
        hint: 'A connection of the request scope opens a client for each request and closes it with the request; at start there is no request, so eager has nothing to open.',
        fix:
          source === 'eager'
            ? `Leave eager out of the options and the config of ${driver} (${this.name}), or leave connectionScope out (process).`
            : `Leave PUBSUB_EAGER out where ${this.name} runs per request, or leave connectionScope out of its options (process).`,
      },
    );
  }

  /**
   * Whether the connection opens at start: `PUBSUB_EAGER`, else its own `eager`, else the driver's
   * default; never with the request scope, whose client opens per request.
   * @throws {DeveloperError} `leyyo.pubsub.eager-request` for `PUBSUB_EAGER=true` on a connection of the
   * request scope.
   */
  private _isEager(): boolean {
    const area = this._areaSettings()?.eager;
    const options = this.resolved();
    if (this._scopeOf(options) === 'request') {
      // A client per request never opens at start, whatever the driver's default says.
      if (area === true) {
        this._refuseEagerRequest('PUBSUB_EAGER');
      }
      return false;
    }
    return (
      area ??
      (options.eager ?? (this.constructor as { defaultEager?: boolean }).defaultEager) === true
    );
  }

  /** The `connectionScope` of the options; `process` without it. */
  private _scopeOf(options: O): PubsubConnectionScope {
    return options.connectionScope ?? 'process';
  }

  /**
   * The attached connection of the root driver a driver built on it shares (`dsr.5.5`): of the same
   * class as `own` (the connection the driver would open), without `.native(...)`, and with the
   * same connection parameters, compared after the config is resolved; when a connection opens
   * (`eager`, `listeners`) is no parameter of it, so an eager root is shared all the same, and
   * `connectionScope` `process` is the default it names.
   * `undefined` when none matches; the driver then opens `own`. `area` is the root's area (`sql`, `cache`); the hooks'
   * `opened` names the shared connection with it (`sharedWith`).
   * @throws {DeveloperError} `leyyo.pubsub.ambiguous-share` when several match.
   */
  protected shareOf<R extends PubsubRoot>(
    own: R,
    attached: readonly R[],
    area: string,
  ): R | undefined {
    const wanted = this._parametersOf(own);
    const matches = attached.filter(
      (r) =>
        r.constructor === own.constructor &&
        r.$leyyo.library === undefined &&
        own.$leyyo.library === undefined &&
        isDeepStrictEqual(this._parametersOf(r), wanted),
    );
    if (matches.length > 1) {
      throw new DeveloperError(
        'leyyo.pubsub.ambiguous-share',
        'Several connections have the parameters of this pub/sub connection',
        {
          connection: this.name,
          driver: this.tech,
          connections: matches.map((r) => r.name),
          hint: `A pub/sub connection shares the ${area} connection with the same parameters; with several such connections it cannot tell which one to use.`,
          fix: `Keep one ${area} connection with these parameters (remove the duplicate setup), or give the pub/sub connection parameters of its own.\nOr give the pub/sub setup .native(...): a connection with library options opens a connection of its own.`,
        },
      );
    }
    const shared = matches[0];
    this._pubsubShared = shared === undefined ? undefined : { area, name: shared.name };
    if (shared !== undefined) {
      log.info('a pub/sub connection shares a connection', {
        pubsub: this.name,
        driver: this.tech,
        connection: shared.name,
      });
    }
    return shared;
  }

  /** What the driver does with its server: the `static direction` of its class. */
  get direction(): ConnectionDirection {
    return (this.constructor as { direction?: ConnectionDirection }).direction ?? 'mixed';
  }

  /**
   * The client of the driver's library, for what Leyyo does not offer. With `connectionScope`
   * `process` it is one object for the process; with `request` it may be the client of the
   * current request only: read it where it is used, never keep it in a field or across requests
   * (Workers refuse a socket of another request).
   * @throws {DeveloperError} `leyyo.pubsub.not-open` before the connection is open: at bootstrap
   * for a connection with subscribers or an eager one, else on its first publish.
   */
  abstract get native(): N;

  /**
   * How long the client of the connection lives: `process` (default), one client opened once and
   * shared by every call until shutdown, so `native` is the same object for every call; `request`,
   * one client per request (an edge driver), so `native` belongs to the request that reads it and
   * is never kept beyond it. Read from the options, so after the config is loaded for a config
   * source.
   */
  get connectionScope(): PubsubConnectionScope {
    return this._scopeOf(this.resolved());
  }

  /**
   * The connection scopes the driver runs: `process` only; a driver that opens a client per
   * request adds `request`. Asked while the connection is built, so a getter, never a field.
   */
  protected get connectionScopes(): readonly PubsubConnectionScope[] {
    return PROCESS_SCOPE;
  }

  /** Whether the connection is open. */
  abstract get isConnected(): boolean;

  /**
   * Whether subscribers may give patterns (`orders.*`); a driver whose system has none says
   * `false`, and a pattern is refused when it subscribes.
   */
  // eslint-disable-next-line @typescript-eslint/class-literal-property-style -- an accessor, so a driver can override it (PostgreSQL)
  get hasPatterns(): boolean {
    return true;
  }

  /**
   * Opens the connection: `PubsubHost` calls it at bootstrap for a connection with subscribers or
   * an eager one, else its first call (a publish) does, after the config is loaded. Does nothing
   * when it is open; concurrent calls share one open. Once open, the hooks are told (`opened`): the connection's own, else
   * those of every data source and of `pubsubs.hook(...)`. It waits at most `callTimeoutMs`; an
   * open that ends later still leaves the connection open. One that never ends (a server that
   * accepts and stays silent) is aborted by a `connect` well after it was given up, which opens
   * anew (`LATE_OPEN_MS`).
   * @param signal ends the wait of this call only, as the timeout does, with a
   * `PubsubUnavailableError` (reason `aborted`).
   * @throws {PubsubTimeoutError} When the open takes longer than `callTimeoutMs`.
   */
  async connect(signal?: AbortSignal): Promise<void> {
    const { callTimeoutMs = CALL_TIMEOUT_MS } = this.resolved();
    this._leaveHungOpen(callTimeoutMs);
    const epoch = this._pubsubEpoch;
    const controller = (this._pubsubOpenAbort ??= new AbortController());
    const opening = (this._pubsubOpening ??= Promise.resolve()
      .then(() => {
        controller.signal.throwIfAborted();
        return this._pubsubOpen(epoch, controller.signal);
      })
      .finally(() => {
        // One left for a newer open clears nothing.
        if (this._pubsubOpenAbort === controller) {
          this._forgetOpen();
        }
      }));
    // Shutdown can cancel the bounded waiter before it attaches to the raw attempt.
    void opening.catch(() => undefined);
    const ended =
      signal === undefined ? controller.signal : AbortSignal.any([controller.signal, signal]);
    try {
      await this.bounded('connect', () => opening, undefined, ended);
    } catch (e) {
      if (this._pubsubOpening === opening) {
        this._pubsubOpenGivenUpAt ??= Date.now();
      }
      if (signal?.aborted === true && e === signal.reason) {
        throw new PubsubUnavailableError({
          connection: this.name,
          driver: this.tech,
          op: 'connect',
          reason: 'aborted',
        });
      }
      throw e;
    }
  }

  /** Aborts and forgets an open that was given up long ago and has not ended. */
  private _leaveHungOpen(callTimeoutMs: number): void {
    const lateMs = callTimeoutMs === 0 ? LATE_OPEN_MS : Math.min(callTimeoutMs, LATE_OPEN_MS);
    if (
      this._pubsubOpenGivenUpAt === undefined ||
      Date.now() - this._pubsubOpenGivenUpAt < lateMs
    ) {
      return;
    }
    const abort = this._pubsubOpenAbort;
    this._forgetOpen();
    abort?.abort(
      new PubsubTimeoutError({
        connection: this.name,
        driver: this.tech,
        op: 'connect',
        timeoutMs: callTimeoutMs,
      }),
    );
  }

  private _forgetOpen(): void {
    this._pubsubOpening = undefined;
    this._pubsubOpenAbort = undefined;
    this._pubsubOpenGivenUpAt = undefined;
  }

  /**
   * Runs one call of the driver within `callTimeoutMs` (`dsr.10.3`). Past it the call's `signal`
   * is aborted (for a library that takes one) and the call fails with `PubsubTimeoutError`; what
   * it still answers later goes to `onLate` (a listener that started is stopped there), and a late
   * failure is dropped.
   * @param op the name of the call, for the error.
   * @throws {PubsubTimeoutError} When the call took longer.
   */
  protected async bounded<T>(
    op: string,
    work: (signal: AbortSignal) => Promise<T>,
    onLate?: (value: T) => Promise<void> | void,
    external?: AbortSignal,
  ): Promise<T> {
    external?.throwIfAborted();
    const timeoutMs = this.resolved().callTimeoutMs ?? CALL_TIMEOUT_MS;
    const controller = new AbortController();
    const signal =
      external === undefined ? controller.signal : AbortSignal.any([controller.signal, external]);
    const running = Promise.resolve().then(() => {
      signal.throwIfAborted();
      return work(signal);
    });
    if (timeoutMs === 0 && external === undefined) {
      return running;
    }
    const interrupted = Promise.withResolvers<typeof LATE>();
    const onAbort = (): void => {
      interrupted.resolve(LATE);
    };
    external?.addEventListener('abort', onAbort, { once: true });
    const timer = timeoutMs === 0 ? undefined : setTimeout(onAbort, timeoutMs);
    try {
      const first = await Promise.race([running.then((value) => ({ value })), interrupted.promise]);
      if (first !== LATE && external?.aborted !== true) {
        return first.value;
      }
    } finally {
      clearTimeout(timer);
      external?.removeEventListener('abort', onAbort);
    }
    const error: unknown =
      external?.aborted === true
        ? external.reason
        : new PubsubTimeoutError({ connection: this.name, driver: this.tech, op, timeoutMs });
    controller.abort(error);
    void running
      .then(
        (value) => onLate?.(value),
        () => undefined,
      )
      .catch((e: unknown) => {
        log.warn('what an interrupted call made later could not be released', e, {
          pubsub: this.name,
          driver: this.tech,
          op,
        });
      });
    throw error;
  }

  /**
   * Closes the driver's connection within `callTimeoutMs` (`dsr.10.3`) and within the close budget
   * `timeoutMs` when one is given: a close that waits on a half-open socket would hold the shutdown
   * until SIGKILL. Past the limit the driver's signal is aborted with `PubsubTimeoutError` and the
   * close is given up with one warning; the driver forgot its client already, so a later `connect`
   * opens a new one. Without a budget, `callTimeoutMs: 0` (or options never read: never opened)
   * waits for the close without a limit.
   */
  private async _disconnectWithin(timeoutMs?: number): Promise<void> {
    const configuredMs = this._pubsubResolved?.callTimeoutMs ?? 0;
    const limits = [configuredMs, timeoutMs ?? 0].filter((ms) => ms > 0);
    const controller = new AbortController();
    const disconnecting = Promise.resolve().then(() => this.disconnect(controller.signal));
    if (limits.length === 0) {
      await disconnecting;
      return;
    }
    const limit = Math.min(...limits);
    if (await timeLimits.outlasts(disconnecting, limit)) {
      controller.abort(
        new PubsubTimeoutError({
          connection: this.name,
          driver: this.tech,
          op: 'close',
          timeoutMs: limit,
        }),
      );
      void disconnecting.catch(() => undefined);
      log.warn('a pub/sub connection did not close within callTimeoutMs; the close is given up', {
        pubsub: this.name,
        driver: this.tech,
        timeoutMs: limit,
      });
      return;
    }
    await disconnecting;
  }

  /**
   * Opens the driver, then tells the hooks once. A connection closed meanwhile (`epoch`) is closed
   * again: a late open must not leave a connection behind.
   */
  private async _pubsubOpen(epoch: number, signal: AbortSignal): Promise<void> {
    try {
      await this.open(signal);
    } catch (e) {
      // An aborted open ends with the reason of its abort, as the caller gave it.
      if (signal.aborted && e === signal.reason) {
        throw e;
      }
      throw this.mapError(e, 'connect');
    }
    if (epoch !== this._pubsubEpoch) {
      await this.disconnect();
      throw new PubsubUnavailableError({ connection: this.name, driver: this.tech, op: 'connect' });
    }
    if (this._pubsubOpenedAt !== undefined) {
      return;
    }
    this._pubsubOpenedAt = Date.now();
    this._pubsubIsClosed = false;
    sourceHookTool.opened(pubsubHooks, {
      area: 'pubsub',
      tech: this.tech,
      name: this.name,
      driver: this,
      settings: this._pubsubSettings,
      options: this.resolved(),
      library: this._pubsubLibrary,
      ...(this._pubsubShared === undefined ? {} : { sharedWith: this._pubsubShared }),
      own: this._pubsubHooks,
    });
  }

  /**
   * Stops the subscribers, waits for their messages, then closes the connection. The hooks are
   * told (`closed`) when it was open, also when the driver fails to close it. Called from a
   * handler, it does not wait for that handler's own subscriber (that would wait for itself). The
   * driver's close of the connection is given up after `callTimeoutMs`, with a warning; with
   * `callTimeoutMs: 0` and no `timeoutMs`, it waits for that close without a limit.
   */
  async close(timeoutMs?: number): Promise<void> {
    this._pubsubEpoch++;
    this._pubsubOpenAbort?.abort(
      new PubsubUnavailableError({ connection: this.name, driver: this.tech, op: 'connect' }),
    );
    const running = [...this._running];
    this._running.clear();
    // A closed connection has no endpoint to read again, until it opens again.
    this._pubsubIsClosed = true;
    running.forEach((r) => r.resuming?.abort());
    const stopping = Promise.allSettled(running.map((r) => this._stop(r)));
    if (timeoutMs === undefined) {
      await stopping;
    } else if (await timeLimits.outlasts(stopping, Math.floor(timeoutMs / 2))) {
      log.warn('pubsub subscribers outlasted the close budget', { pubsub: this.name, timeoutMs });
    }
    try {
      await this._disconnectWithin(
        timeoutMs === undefined ? undefined : Math.max(1, Math.floor(timeoutMs / 2)),
      );
    } finally {
      const openedAt = this._pubsubOpenedAt;
      if (openedAt !== undefined) {
        this._pubsubOpenedAt = undefined;
        sourceHookTool.closed(pubsubHooks, {
          area: 'pubsub',
          tech: this.tech,
          name: this.name,
          openedAt,
          own: this._pubsubHooks,
        });
      }
    }
  }

  /**
   * Asks the server for an answer (`sendPing`), within `callTimeoutMs`; the health check of the
   * connection. In an isolated worker the main thread pings its connection of the name (the relay
   * `leyyo.pubsub.ping`), so nothing opens in the worker.
   * @throws {PubsubUnavailableError} When it does not answer, or not in time.
   */
  async ping(): Promise<void> {
    if (pubsubRelay.isActive) {
      await pubsubRelay.ping(this.name);
      return;
    }
    await this._run('ping', () => this.sendPing());
  }

  /**
   * The subscribers of this pod on the connection and how they are doing, for its health check
   * (iterators included). A subscriber is alive while it takes messages,
   * whether or not its handler runs; one paused by the hub is not down. Pub/sub keeps no backlog,
   * so there is nothing waiting to read.
   */
  subscribers(): readonly PubsubSubscriberState[] {
    return [...this._running].map((running) => ({
      channels: running.channels,
      status: this._statusOf(running),
      handling: running.turn === undefined ? 0 : 1,
    }));
  }

  /** How a subscriber is doing (`subscribers`). */
  private _statusOf(running: Running): SubscriberStatus {
    if (running.isStarting) {
      return 'starting';
    }
    if (running.isPaused) {
      // Paused with no pause holding it: its resume failed and is tried again in the background.
      return this._pauseOf(running) === undefined ? 'down' : 'paused';
    }
    return running.listener === undefined || running.listener.isRunning?.() === false
      ? 'down'
      : 'running';
  }

  /**
   * Waits until every subscriber handled the messages it received so far. Called from a handler,
   * it does not wait for that handler's own subscriber (that would wait for itself).
   */
  async drain(): Promise<void> {
    await Promise.all([...this._running].filter((r) => !this._isOwnTurn(r)).map((r) => r.chain));
  }

  /**
   * Whether the caller runs inside the handler of the subscriber's current message: a call of that
   * handler, not one it left behind after it ended or timed out.
   */
  private _isOwnTurn(running: Running): boolean {
    const turn = this._turns.getStore();
    return turn?.running === running && running.turn === turn;
  }

  /**
   * Publishes one message to whoever listens on the channel now. The channel may be given by its
   * policy; a service outside its writers is warned about once, the message still goes.
   * @throws {DeveloperError} `leyyo.pubsub.invalid-channel`, `leyyo.pubsub.reserved-header`, and
   * `leyyo.core.call-deadline.invalid-time` for a `deadline` that is not a time.
   * @throws {PubsubMessageTooLargeError} When the message is over the limit of the system.
   * @throws {PubsubQuotaError} When the server throttled it or a limit of it was reached.
   * @throws {PubsubTimeoutError} When the call ran out of time.
   * @throws {PubsubUnavailableError} When the server cannot be reached or does not take it.
   */
  async publish<D>(target: MessagingTarget, input: PublishInput<D>): Promise<void> {
    if (pubsubRelay.isActive) {
      // An isolated worker publishes through the main thread's open connection (common-1463).
      await pubsubRelay.publish(this.name, target, input);
      return;
    }
    const channel = typeof target === 'string' ? target : target.target;
    this._checkChannel(channel, false);
    if (typeof target !== 'string') {
      messagingPolicyTool.warnUsed('pubsub', target, 'writer');
    }
    const message = this._wire(input);
    await this._run('publish', () => this.send(this._wirePrefix() + channel, message));
    pubsubMetrics.published(this.name, channel);
    this._writerOf(channel, messagingPolicyTool.policyOf(target))();
  }

  /**
   * Declares that the service publishes to the channel, before its first message: the central
   * application learns of the publisher at start (`@Emit` does it at bootstrap).
   * @throws {DeveloperError} `leyyo.pubsub.invalid-channel`, and `leyyo.core.messaging.not-allowed`
   * when the service is not among the writers of the channel's policy.
   */
  declare(target: MessagingTarget): void {
    const channel = messagingPolicyTool.nameOf(target);
    this._checkChannel(channel, false);
    messagingPolicyTool.checkDeclared('pubsub', target, 'writer');
    const policy = messagingPolicyTool.policyOf(target);
    // Kept, so a hook attached later still learns of it.
    if (this._pubsubDeclared.size < MAX_DECLARED || this._pubsubDeclared.has(channel)) {
      this._pubsubDeclared.set(channel, policy);
    }
    messagingHookTool.declared(pubsubHooks, this._writerEndpoint(channel, policy));
  }

  /**
   * Starts a subscriber of channels and patterns.
   * @throws {DeveloperError} `leyyo.pubsub.invalid-channel`, `leyyo.pubsub.no-channels`,
   * `leyyo.pubsub.no-patterns` for a pattern on a driver without them, and
   * `leyyo.core.messaging.not-allowed` when the service is not among the readers of a policy, and
   * `leyyo.pubsub.request-inbound` for one in `pull` mode on a connection of the request scope,
   * and `leyyo.pubsub.subscribe-in-worker` in an isolated worker.
   * @throws {PubsubUnavailableError} When the server does not take it.
   */
  async subscribe<D>(options: SubscribeOptions<D>): Promise<Subscription> {
    options.signal?.throwIfAborted();
    this._checkNotWorker('subscribe');
    if ((options.mode ?? 'pull') !== 'push') {
      this._checkInboundScope('subscribe');
    }
    return this._startSubscriber(options, options.handler);
  }

  /**
   * Hands in messages a platform received on a channel, for the subscribers in `push` mode (push
   * delivery, `docs/edge.md` E10 of leyyo/common-mono): a push subscription, the queue of an edge
   * runtime or a webhook calls it instead of a driver listening. `channel` is the channel as it
   * travelled, with the connection's `channelPrefix`; `messages` are as a driver receives them
   * (`WireMessage`). Each message goes to every push subscriber whose channels or patterns match,
   * as a received message does (its own `event` context, one after the other per subscriber,
   * `maxPending`, `handlerTimeoutMs`), and the call answers once every one was handled, with a
   * `DeliverResult` per message in their order. Nothing is tried again here (at most once): the
   * platform decides what a `failed` message is worth. Subscribers in `pull` mode never get them.
   */
  async deliver(channel: string, messages: readonly WireMessage[]): Promise<DeliverResult[]> {
    const prefix = this._wirePrefix();
    if (!channel.startsWith(prefix)) {
      return messages.map(() => 'unmatched');
    }
    const own = channel.slice(prefix.length);
    const pushed = [...this._running].filter((r) => r.mode === 'push');
    // Every message is in the chains before any is awaited: the subscribers work side by side.
    const pending = messages.map((m) => Promise.all(pushed.map((r) => r.accept(own, m))));
    const results: DeliverResult[] = [];
    for (const each of pending) {
      const answers = await each;
      results.push(
        answers.reduce<DeliverResult>(
          (worst, r) => (DELIVER_RANK[r] > DELIVER_RANK[worst] ? r : worst),
          'unmatched',
        ),
      );
    }
    return results;
  }

  /**
   * Subscribes to channels and patterns and answers their messages as an async iterator: the
   * subscription runs once the promise resolves, so no message published after it is missed.
   * `for await (const message of await pubsub.iterate('caches.entry-changed', { signal }))`. The
   * iteration ends without an error when `signal` aborts, when the loop leaves, on `stop()` or
   * `await using`, and when the connection closes; the subscription stops then and the messages
   * still held are dropped. It holds at most `maxHeld` messages (the connection's `maxPending` by
   * default); while it holds them, newer ones are dropped and counted as `dropped`. A message is
   * counted `ok` when the loop takes it. The loop runs in the caller's context, not the message's:
   * its correlation id is in `message.headers`; `message.signal` aborts when the iteration ends.
   * @throws {DeveloperError} what `subscribe` throws, `leyyo.pubsub.invalid-options` for a
   * `maxHeld` that is not an integer from 1 to 100000, and `leyyo.pubsub.request-inbound` on a
   * connection of the request scope, and `leyyo.pubsub.subscribe-in-worker` in an isolated worker.
   * @throws {PubsubUnavailableError} When the server does not take it.
   */
  async iterate<D>(
    channels: MessagingTarget | readonly MessagingTarget[],
    options: IterateOptions = {},
  ): Promise<PubsubIterator<D>> {
    this._checkNotWorker('iterate');
    this._checkInboundScope('iterate');
    const [least, most] = LIMITED_OPTIONS.maxPending;
    const maxHeld = options.maxHeld ?? this.resolved().maxPending ?? 1000;
    if (!Number.isSafeInteger(maxHeld) || maxHeld < least || maxHeld > most) {
      throw new DeveloperError(
        'leyyo.pubsub.invalid-options',
        `maxHeld is an integer from ${String(least)} to ${String(most)}`,
        {
          connection: this.name,
          driver: this.tech,
          option: 'maxHeld',
          value: maxHeld,
          hint: 'maxHeld bounds the messages an iterator holds while its loop works on an earlier one.',
          fix: `Give maxHeld as a whole number from ${String(least)} to ${String(most)}, e.g. pubsub.iterate(channels, { signal, maxHeld: 100 }), or leave it out for the maxPending of the connection.`,
        },
      );
    }
    const iterator = new PubsubIteratorImpl<D>(this.name, this.tech, maxHeld, options.signal);
    const subscription = await this._startSubscriber<D>(
      { channels, ...(options.reason === undefined ? {} : { reason: options.reason }) },
      (message, subscribed) => Promise.resolve(iterator.push(message, subscribed)),
      () => {
        iterator.end();
      },
    );
    await iterator.attach(subscription);
    return iterator;
  }

  /**
   * Refuses listening in an isolated worker: the worker answers one call and ends, so a
   * subscription would end with it, and it would need a connection of the worker's own.
   * @throws {DeveloperError} `leyyo.pubsub.subscribe-in-worker`.
   */
  private _checkNotWorker(call: 'subscribe' | 'iterate'): void {
    if (!pubsubRelay.isActive) {
      return;
    }
    throw new DeveloperError(
      'leyyo.pubsub.subscribe-in-worker',
      `An isolated worker cannot ${call} on the pub/sub connection ${this.name}`,
      {
        connection: this.name,
        driver: this.tech,
        call,
        hint: 'An isolated worker answers one call and ends; it opens no pub/sub connection, and a subscription would end with the worker. Only publishes and pings go to the main thread.',
        fix: "Subscribe on the main thread with a @Subscriber class; for a rare heavy message mark it @Lazy() @Isolated(), so each message runs in a worker of its own: @Lazy() @Isolated() @Subscriber() export class ReportSubscriber { @OnChannel('reports.report-requested') async build(data: ReportDto) { ... } }",
      },
    );
  }

  /**
   * Refuses listening on a connection of the request scope (`subscribe` in `pull` mode, `iterate`),
   * as the subscriber pool does: the subscription is held open for longer than the one request its
   * client lives for.
   * @throws {DeveloperError} `leyyo.pubsub.request-inbound`.
   */
  private _checkInboundScope(call: 'subscribe' | 'iterate'): void {
    if (this.connectionScope !== 'request') {
      return;
    }
    const driver = this.constructor.name;
    throw new DeveloperError(
      'leyyo.pubsub.request-inbound',
      `${driver} (${this.name}) opens a client per request, so ${call} cannot listen on it`,
      {
        connection: this.name,
        driver: this.tech,
        call,
        hint: 'A subscription holds its consumer open until it stops; a connection of the request scope closes its client with each request, so the consumer would close with it.',
        fix:
          call === 'subscribe'
            ? `Subscribe on a connection of the process scope (leave connectionScope out of ${this.name}), or give the subscription mode: 'push' and hand its messages in with deliver(...).`
            : `Iterate on a connection of the process scope (leave connectionScope out of ${this.name}), or subscribe with mode: 'push' and hand its messages in with deliver(...).`,
      },
    );
  }

  /** Starts a subscriber; `onEnd` is told when it stops or the connection closes. */
  private async _startSubscriber<D>(
    options: Omit<SubscribeOptions<D>, 'handler'>,
    handler: InnerHandler<D>,
    onEnd?: () => void,
  ): Promise<Subscription> {
    const targets: readonly MessagingTarget[] = Array.isArray(options.channels)
      ? (options.channels as readonly MessagingTarget[])
      : [options.channels as MessagingTarget];
    const given = targets.map((t) => messagingPolicyTool.nameOf(t));
    if (given.length === 0) {
      throw new DeveloperError(
        'leyyo.pubsub.no-channels',
        'A subscriber takes at least a channel',
        {
          connection: this.name,
          driver: this.tech,
          hint: 'A subscriber listens on the channels it is given; with none it would never receive a message.',
          fix: "Give at least one channel or pattern: pubsub.subscribe({ channels: 'caches.entry-changed', handler }).",
        },
      );
    }
    given.forEach((c) => {
      this._checkChannel(c, true);
    });
    targets.forEach((t) => {
      messagingPolicyTool.checkDeclared('pubsub', t, 'reader');
    });
    if (!this.hasPatterns && given.some((c) => c.includes('*'))) {
      throw new DeveloperError(
        'leyyo.pubsub.no-patterns',
        `The ${this.tech} driver takes exact channels only`,
        {
          connection: this.name,
          driver: this.tech,
          channels: given,
          hint: `The ${this.tech} driver cannot listen on patterns; a channel with * would never match.`,
          fix: "Subscribe to the exact channels instead: channels: ['orders.order-created', 'orders.order-paid'].\nOr use a driver that takes patterns (Redis, NATS) for this connection.",
        },
      );
    }
    const exact = given.filter((c) => !c.includes('*'));
    const patterns = given.filter((c) => c.includes('*'));
    const matchers = patterns.map(
      (p) => new RegExp(`^${p.replaceAll('.', '\\.').replaceAll('*', SEGMENT)}$`),
    );
    // The channel or pattern of the subscription a received channel matches; the metrics take it
    // as their label, so a pattern never yields a label value per channel received (`inf.4.3`).
    const subscribedOf = (channel: string): string | undefined =>
      exact.includes(channel)
        ? channel
        : patterns.find((_, index) => matchers[index]?.test(channel));
    // The endpoints of the subscriber, reported to the hooks (`docs/hooks.md` of leyyo/common-mono,
    // section 7): one per channel or pattern; every subscriber gets every message.
    const endpoints: MessagingEndpointInput[] = [];
    const readers = given.map((target, index) => {
      const isPattern = target.includes('*');
      const policy = messagingPolicyTool.policyOf(targets[index] ?? target);
      const endpoint = {
        area: 'pubsub',
        tech: this.tech,
        source: this.name,
        role: 'reader',
        target,
        mode: 'broadcast',
        ...(isPattern ? { isPattern } : {}),
        ...(options.reason === undefined ? {} : { reason: options.reason }),
        ...(policy === undefined ? {} : { policy }),
        own: this._pubsubHooks,
      } as const;
      messagingHookTool.declared(pubsubHooks, endpoint);
      endpoints.push(endpoint);
      return {
        matches: isPattern
          ? (channel: string): boolean => matchers[patterns.indexOf(target)]?.test(channel) === true
          : (channel: string): boolean => channel === target,
        mark: messagingHookTool.observer(pubsubHooks, endpoint),
      };
    });
    const single = readers.length === 1 ? readers[0] : undefined;
    // Messages are handled one after the other, in the order they came, also across a pause.
    const maxPending = this.resolved().maxPending ?? 1000;
    const mode = options.mode ?? 'pull';
    const outcome = options.activationOutcome;
    let active = outcome === undefined;
    let earlyDrops = 0;
    const settle = (started: boolean): void => {
      active = started;
      if (earlyDrops > 0) {
        log.warn('messages were discarded before activation', {
          pubsub: this.name,
          driver: this.tech,
          count: earlyDrops,
          activationSucceeded: started,
        });
      }
    };
    if (outcome !== undefined) {
      void outcome.then(settle, () => {
        settle(false);
      });
    }
    const accept = (channel: string, wire: WireMessage): Promise<DeliverResult> => {
      const subscribed = subscribedOf(channel);
      if (subscribed === undefined) {
        return Promise.resolve('unmatched');
      }
      if (!active) {
        earlyDrops++;
        pubsubMetrics.received(this.name, subscribed, 'dropped');
        return Promise.resolve('dropped');
      }
      // One channel or pattern (the usual case): the message is its own, no second match.
      if (single !== undefined) {
        single.mark();
      } else {
        for (const reader of readers) {
          if (reader.matches(channel)) {
            reader.mark();
          }
        }
      }
      if (running.mode === 'push' && running.isPaused) {
        // Paused by the hub: as a pulling subscriber that unsubscribed, it never gets the message.
        pubsubMetrics.received(this.name, subscribed, 'dropped');
        return Promise.resolve('dropped');
      }
      if (running.pending >= maxPending) {
        // At most once: a subscriber that cannot keep up loses messages, never memory.
        pubsubMetrics.received(this.name, subscribed, 'dropped');
        if (!running.isOverflowing) {
          running.isOverflowing = true;
          log.warn('a subscriber holds too many messages; new ones are dropped', {
            pubsub: this.name,
            driver: this.tech,
            channel: subscribed,
            maxPending,
          });
        }
        return Promise.resolve('dropped');
      }
      running.pending++;
      const done = running.chain.then(async (): Promise<DeliverResult> => {
        try {
          if (running.isDropping) {
            pubsubMetrics.received(this.name, subscribed, 'dropped');
            return 'dropped';
          }
          const turn: Turn = { running };
          running.turn = turn;
          try {
            const result = await this._turns.run(turn, () =>
              this._handle(channel, subscribed, wire, handler, running.stopping.signal),
            );
            return result === 'held' ? 'ok' : result;
          } finally {
            if (running.turn === turn) {
              running.turn = undefined;
            }
          }
        } finally {
          running.pending--;
          if (running.pending < maxPending / 2) {
            running.isOverflowing = false;
          }
        }
      });
      // The next message waits for this one, whatever its end.
      running.chain = done.then(
        () => undefined,
        () => undefined,
      );
      return done;
    };
    let hasStarted = false;
    const running: Running = {
      listener: undefined,
      chain: Promise.resolve(),
      pending: 0,
      isDropping: false,
      isOverflowing: false,
      endpoints,
      mode,
      accept,
      isPaused: false,
      isStarting: false,
      channels: given,
      turn: undefined,
      onEnd,
      stopping: new AbortController(),
      start: async () => {
        // A push subscriber never listens: `deliver` hands its messages in.
        if (mode === 'push') {
          return PUSHED;
        }
        // The caller's signal cancels the setup only: aborted later (an `AbortSignal.timeout`), it
        // neither drops messages nor stops a resume (pubsub-t285).
        let isSetUp = false;
        const listener = await this._run(
          'subscribe',
          (signal) =>
            this.listen({
              signal,
              channels: exact.map((c) => this._wirePrefix() + c),
              patterns: patterns.map((p) => this._wirePrefix() + p),
              onMessage: (wireChannel, wire) => {
                if ((signal.aborted && !isSetUp) || !wireChannel.startsWith(this._wirePrefix())) {
                  return;
                }
                accept(wireChannel.slice(this._wirePrefix().length), wire).catch((e: unknown) => {
                  log.error('a pub/sub message could not be handled', BaseError.from(e), {
                    driver: this.tech,
                    channel: wireChannel,
                  });
                });
              },
            }),
          // A listener that started after its call timed out must not keep listening.
          (late) => late.stop(),
          hasStarted ? undefined : options.signal,
        );
        isSetUp = true;
        hasStarted = true;
        return listener;
      },
    };
    // The hub may pause the subscriber (unsubscribe) and resume it (subscribe again); it starts
    // paused when a pause holds. It is known before it starts, so a pause or a close meanwhile
    // reaches it.
    this._running.add(running);
    const held = this._pauseOf(running);
    if (held === undefined) {
      let listener: WireListener;
      running.isStarting = true;
      try {
        listener = await running.start();
      } catch (e) {
        this._running.delete(running);
        throw e;
      } finally {
        running.isStarting = false;
      }
      if (this._isWanted(running) && running.listener === undefined) {
        running.listener = listener;
      } else {
        // Paused, stopped or closed while it started (or a resume started another listener).
        await listener.stop();
      }
    } else {
      running.isPaused = true;
      this._tellPaused(running, held, true);
    }
    return {
      channels: given,
      stop: async () => {
        running.resuming?.abort();
        if (this._running.delete(running)) {
          await this._stop(running);
        }
      },
    };
  }

  /** The pause of the hub that holds one of the subscription's endpoints, when one does. */
  private _pauseOf(running: Running): MessagingReaderCommand | undefined {
    for (const endpoint of running.endpoints) {
      const held = messagingCommandTool.pauseOf('pubsub', endpoint);
      if (held !== undefined) {
        return held;
      }
    }
    return undefined;
  }

  /**
   * Unsubscribes the subscriptions the command names; one of several channels or patterns pauses as
   * a whole. Messages published while it is paused are never delivered to it (at most once).
   */
  private async _pauseReaders(command: MessagingReaderCommand): Promise<void> {
    for (const running of [...this._running]) {
      if (!running.endpoints.some((e) => messagingCommandTool.matches(command, e))) {
        continue;
      }
      // A pause ends the tries of a failed resume; the next resume begins them again.
      running.resuming?.abort();
      if (running.isPaused) {
        continue;
      }
      running.isPaused = true;
      const listener = running.listener;
      running.listener = undefined;
      await listener?.stop();
      this._tellPaused(running, command, true);
    }
  }

  /**
   * Subscribes again the paused subscriptions the command names, when no other pause holds them.
   * One that cannot start is logged, stays paused and is tried again in the background with a
   * growing wait (`_retryResume`), so it never stays paused once nothing holds it; the others still
   * resume.
   */
  private async _resumeReaders(command: MessagingReaderCommand): Promise<void> {
    for (const running of [...this._running]) {
      if (!running.endpoints.some((e) => messagingCommandTool.matches(command, e))) {
        continue;
      }
      const result = await this._tryResume(running, command);
      if (result !== undefined) {
        log.error('a paused subscriber could not start again; trying later', result, {
          pubsub: this.name,
          driver: this.tech,
        });
        this._retryResume(running, command);
      }
    }
  }

  /**
   * One try to subscribe a paused subscription again: `undefined` when it listens or need not (it
   * is not paused, gone, or a pause holds it), otherwise why it could not start. It stays paused
   * then.
   */
  private async _tryResume(running: Running, command: MessagingReaderCommand): Promise<unknown> {
    if (!running.isPaused || !this._running.has(running) || this._pauseOf(running) !== undefined) {
      return undefined;
    }
    running.isPaused = false;
    let listener: WireListener;
    running.isStarting = true;
    try {
      listener = await running.start();
    } catch (e) {
      running.isPaused = true;
      return (
        e ?? new PubsubUnavailableError({ connection: this.name, driver: this.tech, op: 'resume' })
      );
    } finally {
      running.isStarting = false;
    }
    // Stopped or paused again meanwhile: the subscription, the connection or a pause came first.
    if (!this._isWanted(running) || running.listener !== undefined) {
      await listener.stop();
      return undefined;
    }
    running.listener = listener;
    this._tellPaused(running, command, false);
    return undefined;
  }

  /**
   * Tries to subscribe again a subscription whose resume failed, in the background, with the
   * growing wait of `RESUME_RETRY` (`@leyyo/util-retry`), until it listens, a pause holds it, it is
   * stopped or the connection closes. Each failure is logged.
   */
  private _retryResume(running: Running, command: MessagingReaderCommand): void {
    if (running.resuming !== undefined && !running.resuming.signal.aborted) {
      return;
    }
    const controller = new AbortController();
    running.resuming = controller;
    const signal = controller.signal;
    // Read anew after every await: the compiler would narrow `signal.aborted`.
    const isStopped = (): boolean => signal.aborted;
    void (async () => {
      for (let failures = 1; !isStopped(); failures++) {
        await retryTool.wait(retryTool.delayOf(RESUME_RETRY, failures), signal);
        if (isStopped()) {
          return;
        }
        let result: unknown;
        try {
          result = await this._tryResume(running, command);
        } catch (e) {
          result = e;
        }
        if (result === undefined) {
          if (!running.isPaused) {
            log.info('a paused subscriber started again', { pubsub: this.name, driver: this.tech });
          }
          return;
        }
        if (isStopped()) {
          return;
        }
        log.warn('a paused subscriber could not start again; trying later', result, {
          pubsub: this.name,
          driver: this.tech,
          failures,
        });
      }
    })().finally(() => {
      if (running.resuming === controller) {
        running.resuming = undefined;
      }
    });
  }

  /** Whether a subscription still runs and is not paused; read anew after an await. */
  private _isWanted(running: Running): boolean {
    return this._running.has(running) && !running.isPaused;
  }

  /** Reports the new state of every endpoint of a subscription. */
  private _tellPaused(running: Running, command: MessagingReaderCommand, isPaused: boolean): void {
    const change = {
      ...(command.reason === undefined ? {} : { reason: command.reason }),
      ...(command.by === undefined ? {} : { by: command.by }),
    };
    for (const endpoint of running.endpoints) {
      if (isPaused) {
        messagingHookTool.paused(pubsubHooks, endpoint, change);
      } else {
        messagingHookTool.resumed(pubsubHooks, endpoint, change);
      }
    }
  }

  /**
   * The error class of an error of the library: `PubsubQuotaError` (429) for a call the server
   * throttled or a limit it reached, `PubsubTimeoutError` (504) for a call that ran out of time
   * (`dsr.10.2`), `PubsubAuthenticationError` (500) for refused credentials or a grant.
   * `undefined` (and a driver without it) is `PubsubUnavailableError`, the only class that marks an
   * optional connection down (`dsr.10.1`). Not asked for a failed ping: the ping tells whether the
   * server answers, so any failure of it is `PubsubUnavailableError`.
   */
  protected errorClassOf?(e: unknown): PubsubErrorClass | undefined;

  /**
   * The error of the connection for an error of `op`: an error of the org stays as it is, any other
   * becomes the class of `errorClassOf` (`PubsubUnavailableError` for a ping), with the error as
   * its cause.
   */
  protected mapError(e: unknown, op: string): BaseError {
    if (op === 'ping') {
      // A ping past `callTimeoutMs` is a server that does not answer.
      return e instanceof PubsubUnavailableError
        ? e
        : PubsubUnavailableError.from(e, { connection: this.name, driver: this.tech, op });
    }
    if (e instanceof BaseError) {
      return e;
    }
    const cls = this.errorClassOf?.(e) ?? PubsubUnavailableError;
    return cls.from(e, { connection: this.name, driver: this.tech, op });
  }

  /**
   * Opens the connection of the driver; does nothing when it is open. `connect` calls it. A driver
   * loads its library here (`await import(...)`, types with `import type`), so an application
   * whose connection never opens never loads it.
   */
  protected abstract open(signal?: AbortSignal): Promise<void>;
  /** Asks the server for an answer. */
  protected abstract sendPing(): Promise<void>;
  /** Sends a message to a channel; a message over the system's limit is a `PubsubMessageTooLargeError`. */
  protected abstract send(channel: string, message: WireMessage): Promise<void>;
  /** Starts listening on channels and patterns. */
  protected abstract listen(options: WireListenOptions): Promise<WireListener>;
  /** Closes the connection; listeners are stopped already. */
  protected abstract disconnect(signal?: AbortSignal): Promise<void>;

  /**
   * The publisher side of a channel, made on its first publish or by `declare`. A dropped one
   * (`maxChannels`) is made again on the next publish.
   */
  private _writerOf(channel: string, policy: MessagingPolicy | undefined): () => void {
    let marker = this._pubsubWriters.get(channel);
    if (marker === undefined) {
      marker = messagingHookTool.observer(pubsubHooks, this._writerEndpoint(channel, policy));
      this._pubsubWriters.set(channel, marker);
    }
    return marker;
  }

  /** The endpoints of the living subscribers and of the declared writers; none after a close. */
  private _pubsubEndpoints(): MessagingEndpointInput[] {
    if (this._pubsubIsClosed) {
      return [];
    }
    const writers = [...this._pubsubDeclared].map(([channel, policy]) =>
      this._writerEndpoint(channel, policy),
    );
    return [...[...this._running].flatMap((r) => r.endpoints), ...writers];
  }

  /** The endpoint of the publisher side of a channel. */
  private _writerEndpoint(
    channel: string,
    policy: MessagingPolicy | undefined,
  ): MessagingEndpointInput {
    return {
      area: 'pubsub',
      tech: this.tech,
      source: this.name,
      role: 'writer',
      target: channel,
      ...(policy === undefined ? {} : { policy }),
      own: this._pubsubHooks,
    };
  }

  /**
   * Stops listening, aborts the signals of its handlers (`PubsubUnavailableError`, `op: 'stop'`),
   * the one running and those of the messages held, then waits for them, at most `stopTimeoutMs`;
   * those not handled by then are dropped (a handler that ignores its signal is no longer waited
   * for). From its own handler nothing is aborted: that handler asked for the stop and ends by
   * itself, and the messages held are handled after it, as before.
   */
  private async _stop(running: Running): Promise<void> {
    // From its own handler the chain holds that handler: waiting for it would wait for itself until
    // `stopTimeoutMs` and drop the messages held. The messages held are still handled after it.
    const isOwn = this._isOwnTurn(running);
    if (!isOwn) {
      running.stopping.abort(
        new PubsubUnavailableError({ connection: this.name, driver: this.tech, op: 'stop' }),
      );
    }
    running.onEnd?.();
    try {
      await running.listener?.stop();
    } finally {
      if (!isOwn) {
        await this._waitHeld(running);
      }
    }
  }

  /** Waits for the messages a stopped subscriber holds, at most `stopTimeoutMs`; then drops them. */
  private async _waitHeld(running: Running): Promise<void> {
    const timeoutMs = this.resolved().stopTimeoutMs ?? 10_000;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const isLate = await Promise.race([
      running.chain.then(() => false),
      new Promise<boolean>((resolve) => {
        timer = setTimeout(() => {
          resolve(true);
        }, timeoutMs);
      }),
    ]);
    clearTimeout(timer);
    if (isLate) {
      running.isDropping = true;
      log.warn('a subscriber stopped before it handled the messages it held; they are dropped', {
        pubsub: this.name,
        driver: this.tech,
        pending: running.pending,
        waitedMs: timeoutMs,
      });
    }
  }

  private _wire<D>(input: PublishInput<D>): WireMessage {
    const own = input.headers ?? {};
    for (const name of Object.keys(own)) {
      if (RESERVED_HEADERS.includes(name.toLowerCase())) {
        throw new DeveloperError(
          'leyyo.pubsub.reserved-header',
          'The connection writes this header',
          {
            header: name,
            hint: `The connection writes ${RESERVED_HEADERS.join(', ')} itself; a header of the same name would be overwritten or clash with it.`,
            fix: `Remove "${name}" from headers of publish(...), or give it another name; the data version goes into dataVersion and the deadline into deadline: publish(channel, { data, dataVersion: 2, deadline }).`,
          },
        );
      }
    }
    const dataVersion = input.dataVersion ?? 1;
    if (!Number.isSafeInteger(dataVersion) || dataVersion < 1) {
      throw new DeveloperError(
        'leyyo.pubsub.invalid-data-version',
        'A data version is a positive integer',
        {
          connection: this.name,
          driver: this.tech,
          dataVersion,
          hint: 'The data version tells subscribers which shape the payload has; it starts at 1 and grows with each breaking change. Subscribers drop a message with another one.',
          fix: 'Give a whole number of 1 or more: publish(channel, { data, dataVersion: 2 }), or leave it out for 1.',
        },
      );
    }
    const headers: Record<string, string> = {
      ...own,
      'content-type': 'application/json',
      'data-version': String(dataVersion),
    };
    correlation.toEvent(headers);
    propagation.toHeaders(headers);
    if (input.deadline !== undefined) {
      // The time given for this message, never the deadline of the call that publishes it
      // (server-441).
      callDeadline.toMessage(headers, input.deadline);
    }
    return { value: JSON.stringify(input.data), headers };
  }

  /**
   * Runs the handler in an `event` context and answers how it ended; a failure is logged and the
   * message dropped. A message past its deadline (the `Deadline` header `publish` wrote from
   * `deadline`) is not run: it is dropped with a warning and counted (`dropped`, and
   * `pubsubMetrics.expired`); one in time runs with the time left as the deadline of its call. The
   * header is read in the message's own context, so the context of whoever delivers the message
   * (a request that pushes it, the publisher of a memory connection) gets no deadline from it.
   * `subscribed` is the channel or pattern of the subscription that took it, the metrics' label.
   * `stopping` aborts the handler's signal when its subscriber stops; a failure after that is the
   * stop, not the handler's: the message is counted `dropped` and not logged as an error.
   */
  private async _handle<D>(
    channel: string,
    subscribed: string,
    wire: WireMessage,
    handler: InnerHandler<D>,
    stopping: AbortSignal,
  ): Promise<ReceiveResult | 'held'> {
    const version = wire.headers['data-version'];
    const dataVersion = version === undefined ? 1 : Number(version);
    if (
      version !== undefined &&
      (!/^[1-9][0-9]*$/.test(version) || !Number.isSafeInteger(dataVersion))
    ) {
      log.warn('a pub/sub message with an invalid data-version is dropped', {
        pubsub: this.name,
        driver: this.tech,
        channel,
        dataVersion: version.slice(0, 32),
      });
      pubsubMetrics.received(this.name, subscribed, 'invalid');
      return 'invalid';
    }
    let message: Omit<PubsubMessage<D>, 'signal'>;
    try {
      message = {
        channel,
        data: JSON.parse(wire.value) as D,
        dataVersion,
        headers: wire.headers,
      };
    } catch (e) {
      // The native message of a parse error quotes the payload; only its name and the size go out.
      log.error('a pub/sub message is not JSON', {
        driver: this.tech,
        channel,
        error: e instanceof Error ? (getFqn(e.constructor) ?? e.name) : typeof e,
        sizeBytes: Buffer.byteLength(wire.value),
      });
      pubsubMetrics.received(this.name, subscribed, 'invalid');
      return 'invalid';
    }
    const startedAt = performance.now();
    const correlationId = correlation.fromEvent(wire.headers);
    // The connection's own setting, or `undefined` to leave it to `PROPAGATION_TRUSTED_KINDS`.
    const trusted = this.resolved().isBaggageTrusted;
    // The failure's line belongs to the message, as its handler does: the event context (its
    // correlation id, channel and attempt), never the context of the code that delivered it (the
    // memory driver runs in the publisher's), as the dead-letter step of leyyo/broker-mono does.
    const outcome = await asl.run(
      'event',
      async (): Promise<unknown> => {
        messaging.setAll({
          system: this.tech,
          destination: channel,
          // At most once: every message has one attempt.
          attempt: 1,
          ...(wire.messageId === undefined ? {} : { messageId: wire.messageId }),
        });
        callHandler.set('source', channel);
        propagation.fromInbound(wire.headers, { trusted });
        wire.writeCallFields?.();
        if (callDeadline.fromMessage(wire.headers) === 0) {
          // At most once and nothing kept: pub/sub has no place for a message it gives up on.
          log.warn('a pub/sub message past its deadline is not handled and dropped', {
            pubsub: this.name,
            driver: this.tech,
            channel,
            deadline: headerAliases.find(wire.headers, callDeadline.messageHeader)?.slice(0, 32),
          });
          return EXPIRED;
        }
        try {
          // The span of the message continues the trace it carries (`traceparent`): the handler's
          // span is its child, and the lines written after the handler (its failure, `complete()`
          // of its call-scoped instances, the failure below) carry the trace (broker-329).
          return await this._traced(`process ${channel}`, async () => {
            try {
              return await this._timed(
                (signal, cut) => {
                  // What the handler's calls follow: not the stop of the subscriber (`_timed`).
                  callSignal.set(cut);
                  return handler({ ...message, signal }, subscribed);
                },
                channel,
                stopping,
              );
            } catch (e) {
              if (stopping.aborted) {
                // Its subscriber stopped and aborted it; at most once, the message is gone.
                return 'dropped';
              }
              // A native error of the handler is logged as an error of the org, with it as the
              // cause; thrown again, it ends the span as failed.
              log.error('a pub/sub message could not be handled', BaseError.from(e), {
                driver: this.tech,
                channel,
              });
              throw e;
            }
          });
        } catch {
          return FAILED;
        }
      },
      correlationId === undefined ? {} : { correlationId },
    );
    if (outcome === 'held') {
      // An iterator holds it; it is counted when the loop takes it or the iteration drops it.
      return 'held';
    }
    if (outcome === EXPIRED) {
      pubsubMetrics.expired(this.name, subscribed);
      pubsubMetrics.received(this.name, subscribed, 'dropped');
      return 'dropped';
    }
    if (outcome === 'dropped') {
      pubsubMetrics.received(this.name, subscribed, 'dropped');
      return 'dropped';
    }
    const result: ReceiveResult = outcome === FAILED ? 'failed' : 'ok';
    pubsubMetrics.received(this.name, subscribed, result, (performance.now() - startedAt) / 1000);
    return result;
  }

  /**
   * Runs `work` in a span of the running context, the child of the trace read from the message's
   * headers; ended with the error `work` failed with. Without a tracer it only runs `work`.
   */
  private async _traced<T>(name: string, work: () => Promise<T>): Promise<T> {
    const span = tracing.start(name);
    if (span === undefined) {
      return work();
    }
    try {
      const result = await span.within(work);
      tracing.end(span);
      return result;
    } catch (e) {
      tracing.end(span, BaseError.cast(e));
      throw e;
    }
  }

  /**
   * Runs the handler with a signal of its own. One that runs longer than `handlerTimeoutMs` fails
   * with `HandlerTimeoutError`: its signal is aborted with it, and the failure is answered once the
   * handler ended or `handlerGraceMs` passed; one still running then is logged and left behind.
   * `stopping` aborts the signal too, with its own reason, when the subscriber stops; a handler
   * that ignores it is still waited for up to its time limit.
   *
   * `cut` is the signal of the calls the handler makes (`callSignal`): aborted with the same error
   * at the timeout, never by a stop, so a deploy does not cut a payment in flight. It belongs to
   * this message alone: once the handler ended nothing aborts it.
   */
  private async _timed<T>(
    work: (signal: AbortSignal, cut: AbortSignal) => Promise<T>,
    channel: string,
    stopping: AbortSignal,
  ): Promise<T> {
    const own = this.resolved();
    const timeoutMs = own.handlerTimeoutMs ?? 60_000;
    const graceMs = own.handlerGraceMs ?? timeLimits.graceOf(timeoutMs);
    const controller = new AbortController();
    const cut = new AbortController();
    const onStop = (): void => {
      controller.abort(stopping.reason);
    };
    if (stopping.aborted) {
      onStop();
    } else {
      stopping.addEventListener('abort', onStop, { once: true });
    }
    // A handler that throws at once fails like one that rejects.
    const running = Promise.resolve().then(() => work(controller.signal, cut.signal));
    try {
      return await this._timedOut(running, [controller, cut], channel, timeoutMs, graceMs);
    } finally {
      stopping.removeEventListener('abort', onStop);
    }
  }

  /** The end of a handler within `handlerTimeoutMs`; past it `HandlerTimeoutError`, after its grace. */
  private async _timedOut<T>(
    running: Promise<T>,
    controllers: readonly AbortController[],
    channel: string,
    timeoutMs: number,
    graceMs: number,
  ): Promise<T> {
    if (!(await timeLimits.outlasts(running, timeoutMs))) {
      // Ended in time: its result, or its failure.
      return running;
    }
    const error = new HandlerTimeoutError({ timeoutMs });
    for (const controller of controllers) {
      controller.abort(error);
    }
    if (await timeLimits.outlasts(running, graceMs)) {
      log.error(
        'a timed-out handler did not end within its grace; the subscriber takes the next message while it runs',
        error,
        { pubsub: this.name, driver: this.tech, channel, timeoutMs, graceMs },
      );
    }
    throw error;
  }

  /** `PUBSUB_EAGER` and `PUBSUB_LISTENERS`, once the config is loaded. */
  /**
   * The connection parameters of a root connection, compared by `shareOf`: its options without
   * those that say when it opens (`eager`) or whether it listens (`listeners`), and with
   * `connectionScope` `process` taken as the default it is, so a root that names it still matches
   * one that leaves it out (sql-22).
   */
  private _parametersOf(root: PubsubRoot): unknown {
    const parameters: Record<string, unknown> = { ...root.$leyyo.options() };
    delete parameters['eager'];
    delete parameters['listeners'];
    if (parameters['connectionScope'] === 'process') {
      delete parameters['connectionScope'];
    }
    return plain(parameters);
  }

  private _areaSettings(): PubsubConfig | undefined {
    return config.isLoaded ? config.get(PubsubConfig) : undefined;
  }

  /** The channel prefix on the wire, with its dot; empty without one. */
  private _wirePrefix(): string {
    const prefix = this.resolved().channelPrefix;
    return prefix === undefined ? '' : `${prefix}.`;
  }

  /**
   * @throws {DeveloperError} `leyyo.pubsub.invalid-prefix` for a prefix that is not kebab-case,
   * `leyyo.pubsub.invalid-options` for a number out of its limits (`LIMITED_OPTIONS`).
   */
  private _checkOptions(options: O): void {
    for (const [option, [least, most]] of Object.entries(LIMITED_OPTIONS)) {
      const value = options[option as keyof typeof LIMITED_OPTIONS];
      if (value !== undefined && (!Number.isSafeInteger(value) || value < least || value > most)) {
        throw new DeveloperError(
          'leyyo.pubsub.invalid-options',
          `${option} is an integer from ${String(least)} to ${String(most)}`,
          {
            connection: this.name,
            driver: this.tech,
            option,
            value,
            hint: 'maxPending bounds the messages a subscriber holds, stopTimeoutMs how long a stop waits for them, handlerTimeoutMs and handlerGraceMs how long a handler may take, callTimeoutMs how long a call may take, maxChannels the channels kept; all are whole numbers within their limits.',
            fix: `Give ${option} as a whole number from ${String(least)} to ${String(most)}, e.g. .configure({ ..., maxPending: 1000, stopTimeoutMs: 10000, handlerTimeoutMs: 60000 }), or leave it out for the default.`,
          },
        );
      }
    }
    const prefix = options.channelPrefix;
    if (prefix !== undefined && !NAME.test(prefix)) {
      throw new DeveloperError('leyyo.pubsub.invalid-prefix', 'A channel prefix is kebab-case', {
        connection: this.name,
        driver: this.tech,
        prefix,
        hint: 'The channel prefix is the first segment of every channel on the wire; channel segments are kebab-case.',
        fix: `Give a kebab-case channel prefix: .configure({ ..., channelPrefix: 'orders-test' }), or the config key PUBSUB_${this.tech.toUpperCase()}_CHANNEL_PREFIX (PUBSUB_${this.tech.toUpperCase()}_<NAME>_CHANNEL_PREFIX for a named connection).`,
      });
    }
  }

  private _checkChannel(channel: string, isPatternAllowed: boolean): void {
    if (!(isPatternAllowed ? PATTERN : CHANNEL).test(channel)) {
      throw new DeveloperError(
        'leyyo.pubsub.invalid-channel',
        isPatternAllowed
          ? 'A channel is <domain>.<event-name> in kebab-case; * stands for one segment'
          : 'A channel is <domain>.<event-name> in kebab-case, without *',
        {
          channel,
          hint: isPatternAllowed
            ? 'Channels are named <domain>.<event-name>: at least two dot-separated kebab-case segments; a pattern puts * for a whole segment.'
            : 'Channels are named <domain>.<event-name>: at least two dot-separated kebab-case segments; publishing goes to one exact channel.',
          fix: isPatternAllowed
            ? "Name the channel like 'caches.entry-changed', or the pattern like 'caches.*'."
            : "Publish to an exact channel like 'caches.entry-changed'; patterns ('caches.*') are only for subscribe(...).",
        },
      );
    }
  }

  /**
   * Runs a call of the connection: an optional connection known to be down fails at once (not the
   * ping, which tells whether it is back), the call ends within `callTimeoutMs` (`bounded`, with
   * `onLate` for what it makes later), and the result of the call tells its state (`connections`
   * of `@leyyo/core`). An error of the library becomes the class of `errorClassOf`; only
   * `PubsubUnavailableError` marks the connection down.
   */
  private async _run<T>(
    op: string,
    call: (signal: AbortSignal) => Promise<T>,
    onLate?: (value: T) => Promise<void> | void,
    signal?: AbortSignal,
  ): Promise<T> {
    signal?.throwIfAborted();
    const connection = connections.find('pubsub', this.name);
    if (op !== 'ping') {
      connection?.assertUp();
    }
    const ensure = async (): Promise<void> => {
      // A connection left for its first use opens here; concurrent first calls share one open.
      if (connection !== undefined && !this.isConnected) {
        await connection.ensureOpen();
      }
      if (!this.isConnected) {
        throw new PubsubUnavailableError({ connection: this.name, driver: this.tech, op });
      }
    };
    try {
      if (signal === undefined) {
        await ensure();
      }
      const result = await this.bounded(
        op,
        async (within) => {
          if (signal !== undefined) {
            await ensure();
            within.throwIfAborted();
          }
          return call(within);
        },
        onLate,
        signal,
      );
      connection?.report();
      return result;
    } catch (e) {
      signal?.throwIfAborted();
      const error = this.mapError(e, op);
      connection?.report(error);
      throw error;
    }
  }
}
