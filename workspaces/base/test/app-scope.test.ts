import { afterEach, describe, onTestFinished, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import type { AnyClass } from '@leyyo/core';
import {
  Emit,
  emitted,
  OnChannel,
  Publisher,
  PubsubHost,
  pubsubs,
  Subscriber,
  subscribers,
} from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';

const heard: string[] = [];

@Subscriber()
class FirstSubscriber {
  @OnChannel('scopes.first-seen')
  seen(): Promise<void> {
    heard.push('first');
    return Promise.resolve();
  }
}

@Subscriber()
class SecondSubscriber {
  @OnChannel('scopes.first-seen')
  seen(): Promise<void> {
    heard.push('second');
    return Promise.resolve();
  }
}

// Loaded by the test file, but part of no application: its connection is never attached.
@Subscriber({ pubsub: 'elsewhere' })
class StraySubscriber {
  @OnChannel('scopes.stray-seen')
  seen(): Promise<void> {
    heard.push('stray');
    return Promise.resolve();
  }
}

@Publisher({ pubsub: 'elsewhere' })
class StrayPublisher {
  @Emit('scopes.stray-seen')
  seen(data: unknown): Promise<void> {
    return emitted(data);
  }
}

afterEach(async () => {
  await subscribers.stop();
  subscribers.$testReset();
  pubsubs.$testReset();
  heard.length = 0;
});

/** Starts an application that sees only `classes`, on a fresh memory pub/sub. */
async function start(...classes: AnyClass[]) {
  const pubsub = PubsubMemory.create().configure({}).attach();
  const lifecycle = testTool.lifecycle([PubsubHost, ...classes]);
  onTestFinished(async () => {
    await lifecycle.stop();
  });
  await lifecycle.start();
  return { pubsub, lifecycle };
}

describe('handlers of the application', () => {
  test('[pubsub-t32] subscribers and publishers loaded but not in the application are never started', async () => {
    assert.ok(StraySubscriber.name !== '' && StrayPublisher.name !== '');
    await start(FirstSubscriber);
    testMatch.same(
      subscribers.list().map((s) => s.channels),
      [['scopes.first-seen']],
    );
  });

  test('[pubsub-t33] two applications in one process do not share their subscribers', async () => {
    const first = await start(FirstSubscriber);
    await first.pubsub.publish('scopes.first-seen', { data: {} });
    await testTool.until(() => heard.length === 1);
    await first.lifecycle.stop();
    await subscribers.stop();
    pubsubs.$testReset();

    const second = await start(SecondSubscriber);
    await second.pubsub.publish('scopes.first-seen', { data: {} });
    await testTool.until(() => heard.length === 2);
    await testTool.settle(20);
    testMatch.same(heard, ['first', 'second']);
  });
});
