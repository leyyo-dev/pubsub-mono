import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { stereotypes } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { pubsubs, PubsubHost } from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';

afterEach(() => {
  pubsubs.$testReset();
});

describe('setup', () => {
  test('[pubsub-t90] each setup method is called once', () => {
    const setup = PubsubMemory.create('a').configure({ channelPrefix: 'dev' });
    assert.equal(
      testTool.codeOf(() => setup.configure({ channelPrefix: 'prod' })),
      'leyyo.core.setup.repeated-option',
    );
  });

  test('[pubsub-t91] checks the prefix', () => {
    assert.equal(
      testTool.codeOf(() => PubsubMemory.create('b').configure({ channelPrefix: 'a.b' }).attach()),
      'leyyo.pubsub.invalid-prefix',
    );
  });
});

describe('stereotype', () => {
  test('[pubsub-t92] an attached connection is a `pubsub` with its driver as the sub-kind', () => {
    const main = PubsubMemory.create('main').configure({}).attach();
    assert.equal(stereotypes.of(main)?.kind, 'pubsub');
    assert.equal(stereotypes.of(main)?.sub, 'memory');
  });
});

describe('configure', () => {
  test('[pubsub-t93] the memory pub/sub has no config to read', () => {
    assert.equal(
      testTool.codeOf(() => PubsubMemory.create('ref').configure('leyyo.x.Config').attach()),
      'leyyo.core.config.no-config',
    );
  });

  test('[pubsub-t94] $leyyo.build() makes a connection outside the pool', async () => {
    const owned = PubsubMemory.create('owned').configure({ channelPrefix: 'dev' }).$leyyo.build();
    assert.equal(pubsubs.find('owned'), undefined);
    testMatch.same(owned.$leyyo.options(), { channelPrefix: 'dev' });
    await new PubsubHost().connect();
  });
});
