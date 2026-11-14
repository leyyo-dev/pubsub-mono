import { afterEach, describe, expect, it } from 'vitest';
import { stereotypes } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { pubsubs, PubsubHost } from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';

afterEach(() => {
  pubsubs.$testReset();
});

describe('[3.2] setup', () => {
  it('[3.2.1] each setup method is called once', () => {
    const setup = PubsubMemory.create('a').configure({ channelPrefix: 'dev' });
    expect(testTool.codeOf(() => setup.configure({ channelPrefix: 'prod' }))).toBe(
      'leyyo.pubsub.repeated-option',
    );
  });

  it('[3.2.2] checks the prefix', () => {
    expect(
      testTool.codeOf(() => PubsubMemory.create('b').configure({ channelPrefix: 'a.b' }).attach()),
    ).toBe('leyyo.pubsub.invalid-prefix');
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
  it('[3.5.2] the memory pub/sub has no config to read', () => {
    expect(
      testTool.codeOf(() => PubsubMemory.create('ref').configure('leyyo.x.Config').attach()),
    ).toBe('leyyo.pubsub.no-config');
  });

  it('[3.5.3] $leyyo.build() makes a connection outside the pool', async () => {
    const owned = PubsubMemory.create('owned').configure({ channelPrefix: 'dev' }).$leyyo.build();
    expect(pubsubs.find('owned')).toBeUndefined();
    expect(owned.$leyyo.options()).toEqual({ channelPrefix: 'dev' });
    await new PubsubHost().connect();
  });
});
