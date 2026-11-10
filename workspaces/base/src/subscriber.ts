import {
  builtin,
  compileHandler,
  defineEndpoint,
  defineHost,
  DeveloperError,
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
import type { PubsubMessage, Subscription } from './base.ts';
import { pubsubs } from './pool.ts';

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
  /** The subscriber classes; every `@Subscriber` class by default. */
  readonly subscribers?: readonly AnyClass[];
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
  /** Stops every subscription; `PubsubHost` calls it at shutdown, before the connections close. */
  stop(): Promise<void>;
  /** The running subscriptions, one per `@OnChannel` method. */
  list(): Subscription[];
  /** Only for tests: forgets the subscriptions without stopping them. */
  $testReset(): void;
}

class SubscriberPoolImpl implements SubscriberPool {
  private readonly _subscriptions: Subscription[] = [];

  async mount(options: SubscriberMountOptions = {}): Promise<void> {
    const { subscribers = registry.classesBy(subscriberDef), ...compile } = options;
    for (const cls of subscribers) {
      this._subscriptions.push(...(await this._subscribe(cls, compile)));
    }
  }

  async stop(): Promise<void> {
    const running = this._subscriptions.splice(0);
    await Promise.allSettled(running.map((s) => s.stop()));
  }

  list(): Subscription[] {
    return [...this._subscriptions];
  }

  $testReset(): void {
    this._subscriptions.length = 0;
  }

  private async _subscribe(cls: AnyClass, compile: CompileOptions): Promise<Subscription[]> {
    const [host] = registry.decoratorsOf(cls, { def: subscriberDef });
    const options = (host?.options as SubscriberOptions | undefined) ?? {};
    const pubsub = pubsubs.get(options.pubsub);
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
        subscriptions.push(
          await pubsub.subscribe({ channels, handler: (message) => this._handle(plan, message) }),
        );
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
