import { connections } from '@leyyo/core';
import { PubsubHost, pubsubMetrics, pubsubs, PubsubUnavailableError } from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';
import { dataSourceContractSuite } from '@leyyo/test/vitest';
import { FlakyPubsub } from './fixtures/flaky.ts';

/** A channel of its own for every operation, so a connection tried again subscribes anew. */
let operations = 0;

dataSourceContractSuite(11, {
  area: 'pubsub',
  tech: 'memory',
  pool: pubsubs,
  // The contract opens every connection at bootstrap: eager, as before connections opened on their
  // first use (broker-308, dsr.3.8); the lazy open is covered by pubsub-t164 and the tests after it.
  setup: (name) => FlakyPubsub.flaky(name).configure({ eager: true }),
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
      ? new PubsubUnavailableError({ pubsub: pubsub.name, op: 'connect' })
      : undefined;
  },
  drop: (connection, isDropped) => {
    (connection as FlakyPubsub).isDropped = isDropped;
  },
  infra: true,
  reset: () => {
    connections.$testReset();
    pubsubMetrics.$testReset(); // forgets its metrics; they are created again at their first use
  },
});
