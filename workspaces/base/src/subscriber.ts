import {
  builtin,
  compileHandler,
  connections,
  container as globalContainer,
  defineEndpoint,
  defineHost,
  DeveloperError,
  logger,
  messagingPolicyTool,
  registry,
  stereotypes,
  token,
  type AnyClass,
  type CompileOptions,
  type HandlerPlan,
  type MessagingTarget,
  testResets,
} from '@leyyo/core';
import type { DeliveryMode, PubsubMessage, SubscribeOptions, Subscription } from './base.ts';
import { PubsubUnavailableError } from './errors/pubsub-unavailable.error.ts';
import { pubsubs } from './pool.ts';

const log = logger.named('leyyo.pubsub.SubscriberPool');

/** A subscriber method of an optional connection that is down, subscribed once it is back. */
interface WaitingSubscriber {
  readonly cls: AnyClass;
  readonly connection: string;
  readonly options: SubscribeOptions;
}

/** Options of `@Subscriber`; they hold for every channel of the class. */
export interface SubscriberOptions {
  /** The pub/sub connection it listens on; `main` when left out. */
  readonly pubsub?: string;
}

/** The message a subscriber method handles: `ctx.get(CHANNEL_MESSAGE)` for its channel and headers. */
export const CHANNEL_MESSAGE = token<PubsubMessage>('leyyo.pubsub.ChannelMessage');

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

const subscriberDef = builtin('leyyo.pubsub.Subscriber', () =>
  defineHost<SubscriberOptions | undefined>({
    fqn: 'leyyo.pubsub.Subscriber',
    context: 'event',
    stereotype: 'subscriber',
  }),
);

const onChannelDef = builtin('leyyo.pubsub.OnChannel', () =>
  defineEndpoint<readonly MessagingTarget[]>({
    fqn: 'leyyo.pubsub.OnChannel',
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
  /**
   * The subscriber classes; by default every `@Subscriber` class of `container` (the global one by
   * default), so an application with its own `classes` mounts only its own.
   */
  readonly subscribers?: readonly AnyClass[];
  /**
   * How the subscribers take their messages: `pull` (the default) listens through the drivers;
   * `push` never listens, and the platform hands the messages in with `PubsubBase.deliver`
   * (`docs/edge.md` E10 of leyyo/common-mono).
   */
  readonly mode?: DeliveryMode;
}

/** The subscribers of the process: subscribed once, after the connections are open. */
export interface SubscriberPool {
  /**
   * Compiles the subscriber methods and subscribes each with its channels. `PubsubHost` calls it
   * at bootstrap.
   * @throws {DeveloperError} `leyyo.pubsub.duplicate-channel`, `leyyo.pubsub.not-found`, the checks
   * of `subscribe` and of `compileHandler`.
   */
  mount(options?: SubscriberMountOptions): Promise<void>;
  /**
   * Subscribes the subscribers of an optional connection that was down when they were mounted;
   * `PubsubHost` calls it once the connection is back. A subscriber whose connection is still down
   * keeps waiting.
   */
  mountWaiting(connection: string): Promise<void>;
  /** Stops every subscription; `PubsubHost` calls it at shutdown, before the connections close. */
  stop(): Promise<void>;
  /** The running subscriptions, one per `@OnChannel` method. */
  list(): Subscription[];
  /** Only for tests: forgets the subscriptions and the waiting subscribers without stopping them. */
  $testReset(): void;
}

class SubscriberPoolImpl implements SubscriberPool {
  private readonly _subscriptions: Subscription[] = [];
  private readonly _waiting: WaitingSubscriber[] = [];

  async mount(options: SubscriberMountOptions = {}): Promise<void> {
    const {
      container = globalContainer,
      subscribers = container.classesBy(subscriberDef),
      mode,
      ...given
    } = options;
    const compile = { ...given, container };
    for (const cls of subscribers) {
      this._subscriptions.push(...(await this._subscribe(cls, compile, mode)));
    }
  }

  async mountWaiting(connection: string): Promise<void> {
    for (const entry of this._waiting.filter((w) => w.connection === connection)) {
      try {
        const subscription = await pubsubs.get(connection).subscribe(entry.options);
        this._waiting.splice(this._waiting.indexOf(entry), 1);
        this._subscriptions.push(subscription);
      } catch (e) {
        if (this._isDown(connection, e)) {
          // Down again: the connection is tried again in the background and comes back here.
          return;
        }
        this._waiting.splice(this._waiting.indexOf(entry), 1);
        log.error('a subscriber could not subscribe', e, {
          connection,
          subscriber: entry.cls.name,
        });
      }
    }
  }

  async stop(): Promise<void> {
    this._waiting.length = 0;
    const running = this._subscriptions.splice(0);
    await Promise.allSettled(running.map((s) => s.stop()));
  }

  list(): Subscription[] {
    return [...this._subscriptions];
  }

  $testReset(): void {
    this._subscriptions.length = 0;
    this._waiting.length = 0;
  }

  /** Whether the error is of an optional connection that is down; its subscribers wait for it then. */
  private _isDown(connection: string, e: unknown): boolean {
    const state = connections.find('pubsub', connection);
    return e instanceof PubsubUnavailableError && state !== undefined && !state.isRequired;
  }

  private async _subscribe(
    cls: AnyClass,
    compile: CompileOptions,
    mode: DeliveryMode | undefined,
  ): Promise<Subscription[]> {
    const [host] = registry.decoratorsOf(cls, { def: subscriberDef });
    const options = (host?.options as SubscriberOptions | undefined) ?? {};
    const pubsub = pubsubs.get(options.pubsub);
    // The class listens on the connection (`usedBy` of /infra/ready).
    const connection = connections.find('pubsub', pubsub.name);
    connection?.use(cls.name);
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
    const subscriptions: Subscription[] = [];
    try {
      for (const { plan, channels } of methods) {
        const entry: WaitingSubscriber = {
          cls,
          connection: pubsub.name,
          options: {
            channels,
            ...(mode === undefined ? {} : { mode }),
            handler: (message) => this._handle(plan, message),
          },
        };
        // An optional connection that is down: the method subscribes once it is back.
        if (connection !== undefined && !connection.isRequired && !connection.isUp) {
          this._waiting.push(entry);
          continue;
        }
        try {
          subscriptions.push(await pubsub.subscribe(entry.options));
        } catch (e) {
          if (!this._isDown(pubsub.name, e)) {
            throw e;
          }
          this._waiting.push(entry);
        }
      }
    } catch (e) {
      await Promise.allSettled(subscriptions.map((s) => s.stop()));
      throw e;
    }
    return subscriptions;
  }

  /** Runs the method; an error result is thrown, so the connection logs it. */
  private async _handle(plan: HandlerPlan, message: PubsubMessage): Promise<void> {
    // The plan joins the event context the connection opened, with its correlation id and
    // messaging fields; the message itself stays in the handler context (ctx.6.2).
    const result = await plan.invoke(message.data, (ctx) => {
      ctx.setLocal(CHANNEL_MESSAGE, message);
    });
    if (!result.ok) {
      throw result.error;
    }
  }
}

/** The subscribers of the process. */
export const subscribers: SubscriberPool = new SubscriberPoolImpl();

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.pubsub.subscribers', () => {
  subscribers.$testReset();
});
