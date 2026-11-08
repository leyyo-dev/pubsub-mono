import { afterEach, describe, expect, it } from 'vitest';
import { DeveloperError, stereotypes } from '@leyyo/core';
import { pubsubs, PubsubHost } from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';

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
  pubsubs.$testReset();
});

describe('[3.1] pool', () => {
  it('[3.1.1] finds an attached connection by its name, `main` without one', () => {
    const main = PubsubMemory.create('events').configure({}).attach();
    const unnamed = PubsubMemory.create().configure({}).attach();
    expect(unnamed.name).toBe('main');
    expect(pubsubs.get('events')).toBe(main);
    expect(pubsubs.get()).toBe(unnamed);
    expect(pubsubs.find('other')).toBeUndefined();
    expect(pubsubs.list()).toEqual([main, unnamed]);
  });

  it('[3.1.2] get throws for a missing name', () => {
    expect(codeOf(() => pubsubs.get('other'))).toBe('leyyo.pubsub.not-found');
  });

  it('[3.1.3] refuses a second connection of the same name', () => {
    PubsubMemory.create('main').configure({}).attach();
    expect(codeOf(() => PubsubMemory.create('main').configure({}).attach())).toBe(
      'leyyo.pubsub.duplicate-name',
    );
  });
});

describe('[3.2] setup', () => {
  it('[3.2.1] each setup method is called once and a setup is attached once', () => {
    const setup = PubsubMemory.create('a').configure({ channelPrefix: 'dev' });
    expect(codeOf(() => setup.configure({ channelPrefix: 'prod' }))).toBe(
      'leyyo.pubsub.repeated-option',
    );
    setup.attach();
    expect(codeOf(() => setup.attach())).toBe('leyyo.pubsub.attached');
  });

  it('[3.2.2] checks the name and the prefix', () => {
    expect(codeOf(() => PubsubMemory.create('Main').configure({}).attach())).toBe(
      'leyyo.pubsub.invalid-name',
    );
    expect(
      codeOf(() => PubsubMemory.create('b').configure({ channelPrefix: 'a.b' }).attach()),
    ).toBe('leyyo.pubsub.invalid-prefix');
  });
});

describe('[3.3] host', () => {
  it('[3.3.1] opens every connection at bootstrap and closes them at shutdown', async () => {
    const one = PubsubMemory.create('one').configure({}).attach();
    const two = PubsubMemory.create('two').configure({}).attach();
    const host = new PubsubHost();
    await host.connect();
    expect([one.isConnected, two.isConnected]).toEqual([true, true]);
    await host.close();
    expect([one.isConnected, two.isConnected]).toEqual([false, false]);
  });

  it('[3.3.2] a setup left without attach() and its options stops the bootstrap', async () => {
    PubsubMemory.create('lost');
    await expect(new PubsubHost().connect()).rejects.toThrow(DeveloperError);
  });
});

describe('[3.4] stereotype', () => {
  it('[3.4.1] an attached connection is a `pubsub` with its driver as the sub-kind', () => {
    const main = PubsubMemory.create('main').configure({}).attach();
    expect(stereotypes.of(main)?.kind).toBe('pubsub');
    expect(stereotypes.of(main)?.sub).toBe('memory');
  });
});

describe('[3.5] configure', () => {
  it('[3.5.1] a setup without .configure(...) cannot be attached', () => {
    expect(codeOf(() => PubsubMemory.create('bare').attach())).toBe('leyyo.pubsub.missing-options');
  });

  it('[3.5.2] the memory pub/sub has no config to read', () => {
    expect(codeOf(() => PubsubMemory.create('ref').configure('leyyo.x.Config').attach())).toBe(
      'leyyo.pubsub.no-config',
    );
  });

  it('[3.5.3] $leyyo.build() makes a connection outside the pool', async () => {
    const owned = PubsubMemory.create('owned').configure({ channelPrefix: 'dev' }).$leyyo.build();
    expect(pubsubs.find('owned')).toBeUndefined();
    expect(owned.$leyyo.options()).toEqual({ channelPrefix: 'dev' });
    await new PubsubHost().connect();
  });
});
