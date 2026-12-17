import { connections, type ConnectionDirection, type HookSet, Input, Output } from '@leyyo/core';
import {
  OnChannel,
  type PubsubHook,
  PubsubHost,
  pubsubMetrics,
  pubsubs,
  type PubsubSettings,
  PubsubSetup,
  PubsubUnavailableError,
  Subscriber,
  subscribers,
} from '@leyyo/pubsub';
import { PubsubMemory, type PubsubMemoryOptions } from '@leyyo/pubsub/testing';
import { dataSourceContractSuite } from '@leyyo/test/vitest';
import { FlakyPubsub } from './fixtures/flaky.ts';

/** What the subscriber of the `listen` part got. */
const audits: string[] = [];

/** A memory pub/sub of a driver that only publishes. */
class SendOnlyMemory extends PubsubMemory {
  static override direction: ConnectionDirection = 'outbound';

  static createSendOnly(name?: string): PubsubSetup<SendOnlyMemory, PubsubMemoryOptions> {
    return new PubsubSetup<SendOnlyMemory, PubsubMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new SendOnlyMemory(n, settings, hooks),
      undefined,
    );
  }

  protected constructor(
    name: string,
    settings: PubsubSettings<PubsubMemoryOptions, PubsubMemoryOptions>,
    hooks?: HookSet<PubsubHook>,
  ) {
    super(name, settings, hooks);
  }
}

/** A channel of its own for every operation, so a connection tried again subscribes anew. */
let operations = 0;

dataSourceContractSuite(11, {
  area: 'pubsub',
  tech: 'memory',
  pool: pubsubs,
  // The contract opens every connection at bootstrap: the memory connection is eager by default;
  // `lazy` tests the open on the first use (dsr.3.8), the tests of lazy.test.ts what is the area's
  // own.
  setup: (name) => FlakyPubsub.flaky(name).configure({}),
  bare: (name) => PubsubMemory.create(name),
  host: () => new PubsubHost(),
  // A message published and received, so both the counters and the durations are measured.
  operate: async (connection) => {
    // Every connection of the suite comes from `setup`, so it is a FlakyPubsub.
    const pubsub = connection as FlakyPubsub;
    operations++;
    const channel = `contracts.contract-${String(operations)}-checked`;
    await pubsub.subscribe({ channels: channel, handler: () => Promise.resolve() });
    await pubsub.publish(channel, { data: operations });
    await pubsub.drain();
  },
  unavailable: PubsubUnavailableError,
  failOpen: (connection, isFailing) => {
    const pubsub = connection as FlakyPubsub;
    pubsub.failOpen = isFailing
      ? new PubsubUnavailableError({ connection: pubsub.name, driver: pubsub.tech, op: 'connect' })
      : undefined;
  },
  drop: (connection, isDropped) => {
    (connection as FlakyPubsub).isDropped = isDropped;
  },
  infra: true,
  lazy: {
    setup: (name) => FlakyPubsub.flaky(name).configure({ eager: false }),
    native: (connection) => (connection as FlakyPubsub).native,
    hold: (connection) => {
      let release = (): void => undefined;
      (connection as FlakyPubsub).openGate = new Promise((resolve) => {
        release = resolve;
      });
      return () => {
        release();
      };
    },
  },
  listen: {
    define: (name) => {
      @Subscriber({ pubsub: name })
      class AuditSubscriber {
        @OnChannel('audits.entry-written')
        @Input('string')
        @Output('undefined')
        written(data: string): Promise<void> {
          audits.push(data);
          return Promise.resolve();
        }
      }
      return AuditSubscriber.name;
    },
    setup: (name, isListening) =>
      PubsubMemory.create(name).configure({ listeners: isListening, eager: false }),
    deliver: async (connection) => {
      const pubsub = connection as PubsubMemory;
      const before = audits.length;
      await pubsub.publish('audits.entry-written', { data: 'checked' });
      await pubsub.drain();
      return audits.length > before;
    },
    start: (name) => subscribers.start(name),
    held: (name) => subscribers.held(name),
    running: () => subscribers.list().length,
    heldLine: 'subscribers held back',
    sendOnly: (name) => SendOnlyMemory.createSendOnly(name).configure({}),
    reset: async () => {
      await subscribers.stop();
      subscribers.$testReset();
    },
  },
  reset: () => {
    connections.$testReset();
    pubsubMetrics.$testReset(); // forgets its metrics; they are created again at their first use
  },
});
