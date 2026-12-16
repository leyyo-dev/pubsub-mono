import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, connections, Input, logger, Output, testResets } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  OnChannel,
  PubsubAuthenticationError,
  PubsubHost,
  pubsubs,
  PubsubUnavailableError,
  Subscriber,
  subscribers,
} from '@leyyo/pubsub';
import { FlakyPubsub } from './fixtures/flaky.ts';

afterEach(async () => {
  vi.useRealTimers();
  await subscribers.stop();
  connections.$testReset();
  subscribers.$testReset();
  pubsubs.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

describe('subscribers of an optional connection that comes back', () => {
  test('[pubsub-t195] a subscriber that fails to subscribe with another error than 503 keeps waiting, is tried again with backoff and then receives; the check is DOWN meanwhile', async () => {
    vi.useFakeTimers();
    logger.$testCapture();
    config.load({ sources: [testTool.source()] });
    const got: unknown[] = [];
    @Subscriber({ pubsub: 'events' })
    class PriceSubscriber {
      @OnChannel('prices.price-changed')
      @Input('leyyo.core.Integer')
      @Output('undefined')
      changed(data: number): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    const infra = testTool.infra();
    const events = FlakyPubsub.flaky('events').configure({}).optional().attach();
    events.failOpen = new PubsubUnavailableError({ connection: 'events', op: 'connect' });
    const host = new PubsubHost();
    try {
      await host.connect();
      testMatch.same(subscribers.waiting('events'), [PriceSubscriber.name]);
      const check = infra.checks.get('pubsub-events');
      assert.ok(check !== undefined);
      // Back, but the first subscribe is refused with an error that is not a 503.
      events.failOpen = undefined;
      events.failListen = new PubsubAuthenticationError({ connection: 'events', op: 'subscribe' });
      await vi.advanceTimersByTimeAsync(1000);
      const connection = connections.find('pubsub', 'events');
      assert.equal(connection?.isUp, true);
      assert.equal(connection.isRestoring, true);
      assert.equal(subscribers.list().length, 0);
      testMatch.like(await check.check(new AbortController().signal), {
        status: 'DOWN',
        details: { waiting: [PriceSubscriber.name], connection: 'restoring' },
      });
      // Still refused at the next run: kept, never dropped.
      await vi.advanceTimersByTimeAsync(1000);
      testMatch.same(subscribers.waiting('events'), [PriceSubscriber.name]);
      events.failListen = undefined;
      await vi.advanceTimersByTimeAsync(4000);
      assert.equal(connection.isRestoring, false);
      testMatch.same(subscribers.waiting('events'), []);
      assert.equal(subscribers.list().length, 1);
      await events.publish('prices.price-changed', { data: 7 });
      await events.drain();
      testMatch.same(got, [7]);
      // Mounted: nothing waits, the subscriber runs.
      testMatch.same(await check.check(new AbortController().signal), {
        status: 'UP',
        details: {
          subscribers: [{ channels: ['prices.price-changed'], status: 'running', handling: 0 }],
        },
      });
    } finally {
      await host.close();
    }
  });
});
