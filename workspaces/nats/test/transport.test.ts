import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, transportPolicy } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { pubsubs } from '@leyyo/pubsub';
import { PUBSUB_NATS_CONFIG, PubsubNats } from '@leyyo/pubsub-nats';

afterEach(() => {
  pubsubs.$testReset();
  config.$testReset();
  transportPolicy.$testReset();
});

/** Loads a config of `environment` with `env`. */
function load(environment: string, env: Record<string, string> = {}): void {
  config.load({ sources: [testTool.source({ DEPLOY_ENV: environment, ...env })] });
}

/** The connect options the driver hands nats.js. */
function connectOptionsOf(pubsub: PubsubNats): Record<string, unknown> {
  return (pubsub as unknown as { _connectOptions(): Record<string, unknown> })._connectOptions();
}

describe('transport policy (common-1660)', () => {
  test('[pubsub-t203] off loopback a plain server, tls: null or TLS without verification is refused at attach in production', () => {
    load('production');
    for (const [options, native] of [
      [{ servers: ['nats.internal:4222'], token: 'secret' }, {}],
      [{ servers: ['nats.internal:4222'] }, { tls: null }],
      [{ servers: ['tls://nats.internal:4222'] }, { tls: { rejectUnauthorized: false } }],
    ] as const) {
      assert.equal(
        testTool.codeOf(() => PubsubNats.create().configure(options).native(native).attach()),
        'leyyo.core.transport.refused',
      );
      pubsubs.$testReset();
    }
  });

  test('[pubsub-t204] a tls:// server requires verified TLS of nats.js; a tls of .native(...) goes as it is', () => {
    load('production');
    const own = PubsubNats.create()
      .configure({ servers: ['tls://nats.internal:4222'], token: 'secret' })
      .attach();
    testMatch.same(connectOptionsOf(own)['tls'], {});
    const native = PubsubNats.create('ca')
      .configure({ servers: ['nats.internal:4222'] })
      .native({ tls: { ca: 'a private CA' } })
      .attach();
    testMatch.same(connectOptionsOf(native)['tls'], { ca: 'a private CA' });
    const local = PubsubNats.create('local')
      .configure({ servers: ['localhost:4222'] })
      .attach();
    assert.equal(connectOptionsOf(local)['tls'], undefined);
    testMatch.same(transportPolicy.exceptions(), []);
  });

  test('[pubsub-t205] an exception with a reason is accepted in production, from the options or PUBSUB_NATS_INSECURE_REASON', () => {
    load('production', {
      PUBSUB_NATS_SERVERS: 'nats.internal:4222',
      PUBSUB_NATS_INSECURE_REASON: 'mTLS by the mesh',
    });
    PubsubNats.create().configure(PUBSUB_NATS_CONFIG).attach().$leyyo.options();
    PubsubNats.create('orders')
      .configure({
        servers: ['nats.internal:4222'],
        user: 'app',
        password: 'secret',
        insecure: { reason: 'legacy server on a closed network' },
      })
      .attach();
    testMatch.like(transportPolicy.exceptions(), [
      { kind: 'nats', name: 'main', tls: 'opportunistic', reason: 'mTLS by the mesh' },
      {
        kind: 'nats',
        name: 'orders',
        hasCredentials: true,
        reason: 'legacy server on a closed network',
      },
    ]);
    assert.equal(transportPolicy.exceptions().length, 2);
    assert.equal(
      testTool.codeOf(() =>
        PubsubNats.create('blank')
          .configure({ servers: ['nats.internal:4222'], insecure: { reason: '' } })
          .attach(),
      ),
      'leyyo.core.transport.no-reason',
    );
  });

  test('[pubsub-t206] on loopback a plain connection goes without an exception, also from the config; every server is checked', () => {
    load('production', { PUBSUB_NATS_SERVERS: 'localhost:4222;127.0.0.1:4223' });
    PubsubNats.create().configure(PUBSUB_NATS_CONFIG).attach().$leyyo.options();
    testMatch.same(transportPolicy.exceptions(), []);
    assert.equal(
      testTool.codeOf(() =>
        PubsubNats.create('mixed')
          .configure({ servers: ['localhost:4222', 'nats.internal:4222'] })
          .attach(),
      ),
      'leyyo.core.transport.refused',
    );
  });
});
