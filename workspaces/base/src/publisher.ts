import {
  builtin,
  connections,
  container as globalContainer,
  defineEndpoint,
  defineHost,
  DeveloperError,
  parseInput,
  registry,
  stereotypes,
  type AnyClass,
  type Container,
  type IoOptions,
  type MessagingTarget,
  type UniversalDecorator,
  typeRecords,
} from '@leyyo/core';
import { PUBSUB_DEFAULT_NAME, type PublishInput } from './base.ts';
import { pubsubs } from './pool.ts';
import { pubsubRelay } from './relay.ts';
import { FQN } from './leyyo/namespace.ts';

/** Options of `@Publisher`. */
export interface PublisherOptions {
  /** The pub/sub connection it publishes to; `main` when left out. */
  readonly pubsub?: string;
}

/** Options of `@Emit`. */
export interface EmitSpec {
  /** The channel, by name or by its policy. */
  readonly channel: MessagingTarget;
  /** The version of the payload's shape; 1 by default. */
  readonly dataVersion?: number;
}

/** What a caller of a publisher method may add to a message. */
export interface EmitOptions {
  /** Own headers; the names of `RESERVED_HEADERS` are written by the connection. */
  readonly headers?: Readonly<Record<string, string>>;
  /**
   * The time after which the message is not handled anymore, a `Date` or epoch milliseconds
   * (`deadline` of `PublishInput`); none by default, and never the deadline of the calling call.
   */
  readonly deadline?: Date | number;
}

declare module '@leyyo/core' {
  interface StereotypeMap {
    publisher: true;
  }
}

// The registry is global and tests load the package again, so it is defined once.
if (!stereotypes.has('publisher')) {
  stereotypes.define('publisher', {
    description: 'A class that publishes messages to pub/sub channels',
    suffix: 'publisher',
    overrides: ['service', 'host'],
  });
}

const publisherDef = builtin(FQN.of('Publisher'), () =>
  defineHost<PublisherOptions | undefined>({
    fqn: FQN.of('Publisher'),
    context: 'event-publisher',
    stereotype: 'publisher',
  }),
);

const emitDef = builtin(FQN.of('Emit'), () =>
  defineEndpoint<EmitSpec>({
    fqn: FQN.of('Emit'),
    context: 'event-publisher',
    validate: ({ dataVersion }) => {
      if (dataVersion !== undefined && (!Number.isSafeInteger(dataVersion) || dataVersion < 1)) {
        throw new DeveloperError(
          'leyyo.pubsub.invalid-data-version',
          'A data version is a positive integer',
          {
            dataVersion,
            hint: 'The data version tells consumers the shape of the payload; it starts at 1 and grows with each breaking change.',
            fix: "Give a positive integer: @Emit('orders.order-created', { dataVersion: 2 }), or leave it out for 1.",
          },
        );
      }
    },
  }),
);

/**
 * Makes the `@Emit` methods of a class publish their data to pub/sub channels: the data goes
 * through `@Input` first. The class is injectable.
 * ```ts
 * @Publisher()
 * export class LocalCachePublisher {
 *   @Emit('caches.entry-changed')
 *   @Input(EntryChangedDto)
 *   changed(data: EntryChangedDto, options?: EmitOptions): Promise<void> {
 *     return emitted(data, options);
 *   }
 * }
 * ```
 */
export const Publisher = publisherDef.factory(
  (options?: PublisherOptions): UniversalDecorator<'class'> =>
    (value, context) => {
      publisherDef.decorate(options)(value, context);
      context.addInitializer(function (this: unknown) {
        install(this as AnyClass, options ?? {});
      });
    },
);

/**
 * A method of a `@Publisher` that publishes its first argument to the channel; the second argument
 * takes the headers (`EmitOptions`). Its body is replaced; write `return emitted(data, options)`.
 * The channel may be given by its policy (`@Emit(EntryChanged)`); the publisher is declared at
 * bootstrap, and a service outside the policy's writers is refused then.
 */
export const Emit = emitDef.factory(
  (channel: MessagingTarget, options: { dataVersion?: number } = {}) =>
    emitDef.decorate({ ...options, channel }),
);

/** The publishers of the process. */
export interface PublisherPool {
  /**
   * Declares the channel of every `@Emit` method to its connection, so the central application
   * learns of the publishers at start. `PubsubHost` calls it at bootstrap, after the connections
   * that open at start are open; declaring opens no connection.
   * Only the `@Publisher` classes of `container` (the global one by default) are declared, so an
   * application with its own `classes` declares only its own.
   * With `pubsub`, only the publishers of the connection of that name are declared: the host
   * declares connection by connection, those of a connection attached after its bootstrap hook as
   * it is attached (record-39).
   * @throws {DeveloperError} `leyyo.pubsub.not-found`, `leyyo.core.messaging.not-allowed`.
   */
  declare(container?: Container, pubsub?: string): void;
  /**
   * The names of the connections the `@Publisher` classes of `container` (the global one by
   * default) publish to (`main` without one), attached or not, each once.
   */
  pubsubs(container?: Container): readonly string[];
}

class PublisherPoolImpl implements PublisherPool {
  declare(container: Container = globalContainer, only?: string): void {
    for (const cls of container.classesBy(publisherDef)) {
      if (only !== undefined && this._pubsubOf(cls) !== only) {
        continue;
      }
      const [host] = registry.decoratorsOf(cls, { def: publisherDef });
      const pubsub = pubsubs.get((host?.options as PublisherOptions | undefined)?.pubsub);
      // The class publishes to the connection (`usedBy` of /infra/ready).
      connections.find('pubsub', pubsub.name)?.use(cls.name);
      for (const entry of registry.decoratorsOf(cls, { def: emitDef })) {
        pubsub.declare((entry.options as EmitSpec).channel);
      }
    }
  }

  pubsubs(container: Container = globalContainer): readonly string[] {
    return [...new Set(container.classesBy(publisherDef).map((cls) => this._pubsubOf(cls)))];
  }

  /** The name of the connection a `@Publisher` class publishes to; `main` without one. */
  private _pubsubOf(cls: AnyClass): string {
    const [host] = registry.decoratorsOf(cls, { def: publisherDef });
    return (host?.options as PublisherOptions | undefined)?.pubsub ?? PUBSUB_DEFAULT_NAME;
  }
}

/** The publishers of the process. */
export const publishers: PublisherPool = new PublisherPoolImpl();

/**
 * The body of an `@Emit` method, replaced by `@Publisher`; it takes the method's arguments, so
 * none of them is unused.
 * @throws {DeveloperError} `leyyo.pubsub.not-a-publisher` when it runs: the class has no `@Publisher`.
 */
export function emitted(...call: unknown[]): Promise<void> {
  throw new DeveloperError(
    'leyyo.pubsub.not-a-publisher',
    'An @Emit method runs only in a @Publisher class',
    {
      args: call.length,
      hint: '@Publisher replaces the body of every @Emit method; without it the placeholder body runs.',
      fix: "Put @Publisher() on the class of the @Emit method:\n@Publisher()\nexport class OrderPublisher {\n  @Emit('orders.order-created')\n  created(data: OrderDto, options?: EmitOptions): Promise<void> {\n    return emitted(data, options);\n  }\n}",
    },
  );
}

/**
 * Writes the publishing method of every `@Emit` member.
 * @throws {DeveloperError} `leyyo.pubsub.no-emit` when the class has none.
 */
function install(cls: AnyClass, options: PublisherOptions): void {
  const entries = registry.decoratorsOf(cls, { def: emitDef });
  if (entries.length === 0) {
    throw new DeveloperError(
      'leyyo.pubsub.no-emit',
      `@Publisher ${cls.name} has no @Emit methods`,
      {
        target: cls.name,
        hint: 'A @Publisher publishes through its @Emit methods; a class without them publishes nothing.',
        fix: `Add an @Emit method to ${cls.name}:\n@Emit('orders.order-created')\ncreated(data: OrderDto, options?: EmitOptions): Promise<void> {\n  return emitted(data, options);\n}\nOr remove @Publisher() from ${cls.name}.`,
      },
    );
  }
  const inputDef = registry.find('leyyo.core.Input');
  const proto = cls.prototype as Record<string, unknown>;
  for (const entry of entries) {
    const member = entry.member ?? '';
    const spec = entry.options as EmitSpec;
    const [input] =
      inputDef === undefined ? [] : registry.decoratorsOf(cls, { def: inputDef, member });
    const given = (input?.options as IoOptions | undefined)?.type;
    // Without @Input the data is checked against the method's recorded input (types.json of
    // leyyo extract), as the receiver of the same type checks it; the record is read at the first send.
    let recorded: string | undefined | null = null;
    const checked = (data: unknown): unknown => {
      if (given === undefined && recorded === null) {
        const input = typeRecords.signatureOf(cls, member)?.input;
        recorded = input === 'void' || input === 'undefined' ? undefined : input;
      }
      const type = given ?? recorded ?? undefined;
      return type === undefined ? data : parseInput(data, type);
    };
    Object.defineProperty(proto, member, {
      value: async (data: unknown, emit: EmitOptions = {}): Promise<void> => {
        const input: PublishInput = {
          data: checked(data),
          ...(spec.dataVersion === undefined ? {} : { dataVersion: spec.dataVersion }),
          ...(emit.headers === undefined ? {} : { headers: emit.headers }),
          ...(emit.deadline === undefined ? {} : { deadline: emit.deadline }),
        };
        // An isolated worker has no connection of its own: the main thread publishes (common-1463).
        if (pubsubRelay.isActive) {
          await pubsubRelay.publish(options.pubsub, spec.channel, input);
          return;
        }
        await pubsubs.get(options.pubsub).publish(spec.channel, input);
      },
      writable: true,
      configurable: true,
    });
  }
}
