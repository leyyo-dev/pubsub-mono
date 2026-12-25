import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, connections, testResets } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { PubsubHost, pubsubs, subscribers } from '@leyyo/pubsub';
import { PUBSUB_NATS_CONFIG, PubsubNats } from '@leyyo/pubsub-nats';

/** Whether the library was loaded, and how many connections it made. */
const library = vi.hoisted(() => ({ isLoaded: false, connections: 0 }));

// A stand-in of the NATS client that tells when it is loaded; no server is needed.
vi.mock('@nats-io/transport-node', () => {
  library.isLoaded = true;
  return {
    connect: () => {
      library.connections += 1;
      let isClosed = false;
      let closed = (): void => undefined;
      const ended = new Promise<undefined>((resolve) => {
        closed = () => {
          resolve(undefined);
        };
      });
      return Promise.resolve({
        isClosed: () => isClosed,
        closed: () => ended,
        close: () => {
          isClosed = true;
          closed();
          return Promise.resolve();
        },
        flush: () => Promise.resolve(),
        status: () => ({
          [Symbol.asyncIterator]: () => ({
            next: async () => {
              await ended;
              return { done: true, value: undefined };
            },
          }),
        }),
      });
    },
    headers: () => new Map<string, string>(),
  };
});

afterEach(async () => {
  await subscribers.stop();
  connections.$testReset();
  subscribers.$testReset();
  pubsubs.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

describe('a NATS connection opened on its first use', () => {
  test('[pubsub-t168] the library loads only when the connection opens; PUBSUB_NATS_EAGER and _LISTENERS are read from its config', async () => {
    config.load({ sources: [testTool.source({ PUBSUB_NATS_SERVERS: 'localhost:44222' })] });
    const lazy = PubsubNats.create().configure(PUBSUB_NATS_CONFIG).attach();
    const host = new PubsubHost();
    await host.connect();
    assert.equal(library.isLoaded, false);
    assert.equal(lazy.isConnected, false);
    await lazy.connect();
    assert.equal(library.isLoaded, true);
    assert.equal(library.connections, 1);
    await host.close();
    pubsubs.$testReset();
    connections.$testReset();
    config.$testReset();
    config.load({
      sources: [
        testTool.source({
          PUBSUB_NATS_SERVERS: 'localhost:44222',
          PUBSUB_NATS_EAGER: 'true',
          PUBSUB_NATS_LISTENERS: 'off',
        }),
      ],
    });
    const eager = PubsubNats.create().configure(PUBSUB_NATS_CONFIG).attach();
    assert.equal(eager.$leyyo.isEager(), true);
    assert.equal(eager.$leyyo.isListening(), false);
    const again = new PubsubHost();
    await again.connect();
    assert.equal(eager.isConnected, true);
    assert.equal(library.connections, 2);
    await again.close();
  });
});
