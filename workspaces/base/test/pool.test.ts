import { afterEach, describe, expect, it } from 'vitest';
import { DeveloperError, stereotypes } from '@leyyo/core';
import { pubSubs, PubSubHost } from '@leyyo/pubsub';
import { MemoryPubSub } from '@leyyo/pubsub/testing';

/** The key of a developer error, or `undefined` for anything else. */
function codeOf(call: () => unknown): string | undefined {
  try {
    call();
  } catch (e) {
    return e instanceof DeveloperError ? e.code : undefined;
  }
  return undefined;
}

afterEach(() => {
  pubSubs.$testReset();
});

describe('[3.1] pool', () => {
  it('[3.1.1] finds an attached connection by its name, `default` without one', () => {
    const main = MemoryPubSub.create('main').attach();
    const unnamed = MemoryPubSub.create().attach();
    expect(pubSubs.get('main')).toBe(main);
    expect(pubSubs.get()).toBe(unnamed);
    expect(pubSubs.find('other')).toBeUndefined();
    expect(pubSubs.list()).toEqual([main, unnamed]);
  });

  it('[3.1.2] get throws for a missing name', () => {
    expect(codeOf(() => pubSubs.get('other'))).toBe('leyyo.pubsub.not-found');
  });

  it('[3.1.3] refuses a second connection of the same name', () => {
    MemoryPubSub.create('main').attach();
    expect(codeOf(() => MemoryPubSub.create('main').attach())).toBe('leyyo.pubsub.duplicate-name');
  });
});

describe('[3.2] setup', () => {
  it('[3.2.1] each setup method is called once and a setup is attached once', () => {
    const setup = MemoryPubSub.create('a').pubsub({ prefix: 'dev' });
    expect(codeOf(() => setup.pubsub({ prefix: 'prod' }))).toBe('leyyo.pubsub.repeated-option');
    setup.attach();
    expect(codeOf(() => setup.attach())).toBe('leyyo.pubsub.attached');
  });

  it('[3.2.2] checks the name and the prefix', () => {
    expect(codeOf(() => MemoryPubSub.create('Main').attach())).toBe('leyyo.pubsub.invalid-name');
    expect(codeOf(() => MemoryPubSub.create('b').pubsub({ prefix: 'a.b' }).attach())).toBe(
      'leyyo.pubsub.invalid-prefix',
    );
  });
});

describe('[3.3] host', () => {
  it('[3.3.1] opens every connection at bootstrap and closes them at shutdown', async () => {
    const one = MemoryPubSub.create('one').attach();
    const two = MemoryPubSub.create('two').attach();
    const host = new PubSubHost();
    await host.connect();
    expect([one.isConnected, two.isConnected]).toEqual([true, true]);
    await host.close();
    expect([one.isConnected, two.isConnected]).toEqual([false, false]);
  });

  it('[3.3.2] a setup never attached stops the bootstrap', async () => {
    MemoryPubSub.create('lost');
    await expect(new PubSubHost().connect()).rejects.toThrow(DeveloperError);
  });
});

describe('[3.4] stereotype', () => {
  it('[3.4.1] an attached connection is a `pubsub` with its driver as the sub-kind', () => {
    const main = MemoryPubSub.create('main').attach();
    expect(stereotypes.of(main)?.kind).toBe('pubsub');
    expect(stereotypes.of(main)?.sub).toBe('memory');
  });
});
