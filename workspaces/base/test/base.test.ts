import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  asl,
  config,
  defineAslRules,
  DeveloperError,
  HandlerTimeoutError,
  logger,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { pubsubEnvelope, PubsubUnavailableError, pubsubs } from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';

afterEach(() => {
  pubsubs.$testReset();
  logger.$testReset();
});

/** A connected memory pub/sub. */
async function open(prefix?: string, isBaggageTrusted?: boolean): Promise<PubsubMemory> {
  const setup = PubsubMemory.create();
  const pubsub = setup
    .configure({
      ...(prefix === undefined ? {} : { channelPrefix: prefix }),
      ...(isBaggageTrusted === undefined ? {} : { isBaggageTrusted }),
    })
    .attach();
  await pubsub.connect();
  return pubsub;
}

describe('prefix', () => {
  test('[pubsub-t34] the prefix is on the wire, never in the received channel', async () => {
    const pubsub = await open('dev');
    const got: string[] = [];
    await pubsub.subscribe({
      channels: 'orders.*',
      handler: (m) => {
        got.push(m.channel);
        return Promise.resolve();
      },
    });
    await pubsub.publish('orders.order-created', { data: 1 });
    await pubsub.drain();
    testMatch.same([...pubsub.native.keys()], ['dev.orders.order-created']);
    testMatch.same(got, ['orders.order-created']);
  });
});

describe('delivery', () => {
  test('[pubsub-t35] a channel matched by two entries of one subscription comes twice', async () => {
    const pubsub = await open();
    let count = 0;
    await pubsub.subscribe({
      channels: ['orders.order-created', 'orders.*'],
      handler: () => {
        count++;
        return Promise.resolve();
      },
    });
    await pubsub.publish('orders.order-created', { data: 1 });
    await pubsub.drain();
    assert.equal(count, 2);
  });

  test('[pubsub-t36] a failing handler is logged with its channel', async () => {
    const pubsub = await open();
    const lines = logger.$testCapture();
    await pubsub.subscribe({
      channels: 'orders.order-created',
      handler: () => Promise.reject(new Error('broken')),
    });
    await pubsub.publish('orders.order-created', { data: 1 });
    await pubsub.drain();
    assert.ok(lines.map((l) => l.message).includes('a pub/sub message could not be handled'));
  });

  test("[pubsub-t158] a failing handler's line is in the message's context, its error one of the org", async () => {
    const pubsub = await open();
    const lines = logger.$testCapture();
    await pubsub.subscribe({
      channels: 'orders.order-created',
      handler: () => Promise.reject(new Error('broken')),
    });
    await asl.run(
      'test',
      async () => {
        await pubsub.publish('orders.order-created', { data: 1 });
      },
      { correlationId: 'corr-158' },
    );
    await pubsub.drain();
    const line = lines.find((l) => l.message === 'a pub/sub message could not be handled');
    assert.ok(line !== undefined);
    assert.equal(line.context?.kind, 'event');
    assert.equal(line.context.correlationId, 'corr-158');
    assert.notEqual(line.error?.name, 'Error');
    assert.equal(line.error?.causes?.[0]?.name, 'Error');
  });

  test('[pubsub-t37] close waits for the messages already received', async () => {
    const pubsub = await open();
    const done: number[] = [];
    await pubsub.subscribe<number>({
      channels: 'orders.order-created',
      handler: async (m) => {
        await testTool.settle(20);
        done.push(m.data);
      },
    });
    await pubsub.publish('orders.order-created', { data: 1 });
    await pubsub.close();
    testMatch.same(done, [1]);
  });
});

describe('propagation', () => {
  test('[pubsub-t38] the propagated context fields reach a trusting subscriber, in the baggage header', async () => {
    const tenant = defineAslRules<{ tenantId: string }>('test.pubsub.Tenant', {
      tenantId: { type: 'leyyo.core.PlainText', propagate: true, maxLength: 64 },
    });
    const pubsub = await open(undefined, true);
    const seen: (string | undefined)[] = [];
    await pubsub.subscribe({
      channels: 'orders.order-created',
      handler: () => {
        seen.push(tenant.tenantId);
        return Promise.resolve();
      },
    });
    await asl.run('test', async () => {
      tenant.set('tenantId', 't-7');
      await pubsub.publish('orders.order-created', { data: 1 });
    });
    await pubsub.drain();
    testMatch.same(seen, ['t-7']);
    const [sent] = pubsub.native.get('orders.order-created') ?? [];
    assert.equal(sent?.headers['baggage'], 'test.pubsub.Tenant.tenantId=%22t-7%22');
  });
  test('[pubsub-t39] without isBaggageTrusted the baggage header is written but never read', async () => {
    const tenant = defineAslRules<{ tenantId: string }>('test.pubsub.Tenant2', {
      tenantId: { type: 'leyyo.core.PlainText', propagate: true, maxLength: 64 },
    });
    const pubsub = await open();
    const seen: (string | undefined)[] = [];
    await pubsub.subscribe({
      channels: 'orders.order-created',
      handler: () => {
        seen.push(tenant.tenantId);
        return Promise.resolve();
      },
    });
    await asl.run('test', async () => {
      tenant.set('tenantId', 't-7');
      await pubsub.publish('orders.order-created', { data: 1 });
    });
    await pubsub.drain();
    testMatch.same(seen, [undefined]);
    const [sent] = pubsub.native.get('orders.order-created') ?? [];
    assert.equal(sent?.headers['baggage'], 'test.pubsub.Tenant2.tenantId=%22t-7%22');
  });
  test('[pubsub-t40] without a setting of the connection, PROPAGATION_TRUSTED_KINDS decides by the subscriber kind', async () => {
    const tenant = defineAslRules<{ tenantId: string }>('test.pubsub.KindTenant', {
      tenantId: { type: 'leyyo.core.PlainText', propagate: true, maxLength: 64 },
    });
    const pubsub = await open();
    const seen: (string | undefined)[] = [];
    await pubsub.subscribe({
      channels: 'orders.order-created',
      handler: () => {
        seen.push(tenant.tenantId);
        return Promise.resolve();
      },
    });
    try {
      for (const kinds of ['grpc;event', 'grpc']) {
        config.$testReset();
        config.load({ sources: [testTool.source({ PROPAGATION_TRUSTED_KINDS: kinds }, 'env')] });
        await asl.run('test', async () => {
          tenant.set('tenantId', 't-7');
          await pubsub.publish('orders.order-created', { data: 1 });
        });
        await pubsub.drain();
      }
    } finally {
      config.$testReset();
    }
    testMatch.same(seen, ['t-7', undefined]);
  });
});

describe('invalid messages', () => {
  test('[pubsub-t41] a message that is not JSON is logged with its size, never its payload', async () => {
    const pubsub = await open();
    const lines = logger.$testCapture();
    let calls = 0;
    await pubsub.subscribe({
      channels: 'orders.order-created',
      handler: () => {
        calls++;
        return Promise.resolve();
      },
    });
    const value = '{"token":"s3cr3t-value"';
    // A server delivers what a publisher outside the connection wrote; send is the wire side.
    const wire = pubsub as unknown as {
      send(
        channel: string,
        message: { value: string; headers: Record<string, string> },
      ): Promise<void>;
    };
    await wire.send('orders.order-created', { value, headers: {} });
    await pubsub.drain();
    assert.equal(calls, 0);
    const line = lines.find((l) => l.message === 'a pub/sub message is not JSON');
    testMatch.same(line?.fields, {
      driver: 'memory',
      channel: 'orders.order-created',
      error: 'SyntaxError',
      sizeBytes: value.length,
    });
    assert.ok(!JSON.stringify(lines).includes('s3cr3t'));
  });
});

describe('backlog', () => {
  test('[pubsub-t42] a subscriber holds at most maxPending messages; more are dropped, logged once', async () => {
    const pubsub = PubsubMemory.create().configure({ maxPending: 2 }).attach();
    await pubsub.connect();
    const lines = logger.$testCapture();
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const handled: number[] = [];
    await pubsub.subscribe({
      channels: 'orders.order-created',
      handler: async (m) => {
        await gate;
        handled.push(m.data as number);
      },
    });
    for (const n of [1, 2, 3, 4, 5]) {
      await pubsub.publish('orders.order-created', { data: n });
    }
    release();
    await pubsub.drain();
    testMatch.same(handled, [1, 2]);
    assert.equal(
      lines.filter((l) => l.message.startsWith('a subscriber holds too many messages')).length,
      1,
    );
    await pubsub.close();
  });

  test('[pubsub-t43] a stop waits for the held messages at most stopTimeoutMs, then drops them', async () => {
    const pubsub = PubsubMemory.create().configure({ stopTimeoutMs: 50 }).attach();
    await pubsub.connect();
    let calls = 0;
    const subscription = await pubsub.subscribe({
      channels: 'orders.order-created',
      handler: () => {
        calls++;
        return new Promise<void>(() => undefined);
      },
    });
    await pubsub.publish('orders.order-created', { data: 1 });
    await pubsub.publish('orders.order-created', { data: 2 });
    const startedAt = performance.now();
    await subscription.stop();
    await pubsub.close();
    assert.ok(performance.now() - startedAt < 1000);
    assert.equal(calls, 1);
  });

  test('[pubsub-t44] maxPending and stopTimeoutMs out of their limits are refused', () => {
    for (const options of [{ maxPending: 0 }, { maxPending: 100_001 }, { stopTimeoutMs: -1 }]) {
      assert.throws(() => PubsubMemory.create().configure(options).attach());
      pubsubs.$testReset();
    }
  });
});

describe('envelope', () => {
  test('[pubsub-t45] packs headers and value; unpacks only an envelope, and only text header values', () => {
    const text = pubsubEnvelope.pack({ value: '{"a":1}', headers: { 'data-version': '2' } });
    testMatch.same(pubsubEnvelope.unpack(text), {
      value: '{"a":1}',
      headers: { 'data-version': '2' },
    });
    assert.equal(pubsubEnvelope.unpack('not json'), undefined);
    assert.equal(pubsubEnvelope.unpack('{"v":1,"h":{}}'), undefined);
    testMatch.same(pubsubEnvelope.unpack('{"v":"x","h":{"a":"1","b":{"x":1},"c":2}}'), {
      value: 'x',
      headers: { a: '1' },
    });
  });
});

describe('handler timeout', () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  test('[pubsub-t46] a handler that ignores its signal is aborted; the next message waits for its grace, then runs', async () => {
    vi.useFakeTimers();
    const pubsub = PubsubMemory.create()
      .configure({ handlerTimeoutMs: 1000, handlerGraceMs: 500 })
      .attach();
    await pubsub.connect();
    const lines = logger.$testCapture();
    const started: number[] = [];
    const signals: AbortSignal[] = [];
    await pubsub.subscribe({
      channels: 'orders.order-created',
      handler: (m) => {
        started.push(m.data as number);
        signals.push(m.signal);
        return m.data === 1 ? new Promise<void>(() => undefined) : Promise.resolve();
      },
    });
    await pubsub.publish('orders.order-created', { data: 1 });
    await pubsub.publish('orders.order-created', { data: 2 });
    await vi.advanceTimersByTimeAsync(1200);
    // Timed out and aborted; within its grace the next message still waits.
    assert.equal(signals[0]?.aborted, true);
    assert.ok(signals[0].reason instanceof HandlerTimeoutError);
    testMatch.same(started, [1]);
    await vi.advanceTimersByTimeAsync(400);
    // After the grace the subscriber moves on, logged as an error.
    testMatch.same(started, [1, 2]);
    assert.equal(
      lines.some((l) => l.message.startsWith('a timed-out handler did not end within its grace')),
      true,
    );
    await pubsub.close();
  });

  test('[pubsub-t47] a handler that honours its signal ends within the grace; the next one starts then', async () => {
    vi.useFakeTimers();
    const pubsub = PubsubMemory.create().configure({ handlerTimeoutMs: 1000 }).attach();
    await pubsub.connect();
    let running = 0;
    let most = 0;
    const ended: number[] = [];
    await pubsub.subscribe({
      channels: 'orders.order-created',
      handler: (m) => {
        running++;
        most = Math.max(most, running);
        return new Promise<void>((_resolve, reject) => {
          m.signal.addEventListener('abort', () => {
            setTimeout(() => {
              running--;
              ended.push(m.data as number);
              reject(m.signal.reason as Error);
            }, 200);
          });
        });
      },
    });
    await pubsub.publish('orders.order-created', { data: 1 });
    await pubsub.publish('orders.order-created', { data: 2 });
    await vi.advanceTimersByTimeAsync(5000);
    testMatch.same(ended, [1, 2]);
    assert.equal(most, 1);
    await pubsub.close();
  });

  test('[pubsub-t48] handlerTimeoutMs and handlerGraceMs out of their limits are refused', () => {
    for (const options of [
      { handlerTimeoutMs: 0 },
      { handlerTimeoutMs: 3_600_001 },
      { handlerGraceMs: -1 },
      { handlerGraceMs: 1.5 },
    ]) {
      assert.throws(() => PubsubMemory.create().configure(options).attach());
      pubsubs.$testReset();
    }
  });
});

describe('stop aborts the handlers', () => {
  /** A handler that records its signal and ends, rejecting, once the signal aborts. */
  const honouring =
    (signals: AbortSignal[]) =>
    (m: { signal: AbortSignal }): Promise<void> => {
      signals.push(m.signal);
      return new Promise<void>((_resolve, reject) => {
        const end = (): void => {
          reject(m.signal.reason as Error);
        };
        if (m.signal.aborted) {
          end();
        } else {
          m.signal.addEventListener('abort', end, { once: true });
        }
      });
    };

  test("[pubsub-t154] a stop aborts the running handler and those of the messages held (PubsubUnavailableError, op 'stop'); it ends at once, nothing is logged as failed", async () => {
    const pubsub = PubsubMemory.create()
      .configure({ handlerTimeoutMs: 60_000, stopTimeoutMs: 10_000 })
      .attach();
    await pubsub.connect();
    const lines = logger.$testCapture();
    const signals: AbortSignal[] = [];
    const subscription = await pubsub.subscribe({
      channels: 'orders.order-created',
      handler: honouring(signals),
    });
    await pubsub.publish('orders.order-created', { data: 1 });
    await pubsub.publish('orders.order-created', { data: 2 });
    await testTool.until(() => signals.length === 1);
    const startedAt = performance.now();
    await subscription.stop();
    assert.ok(performance.now() - startedAt < 1000);
    assert.equal(signals.length, 2);
    for (const signal of signals) {
      assert.equal(signal.aborted, true);
      assert.ok(signal.reason instanceof PubsubUnavailableError);
      assert.equal(signal.reason.params['op'], 'stop');
    }
    assert.equal(
      lines.some((l) => l.message === 'a pub/sub message could not be handled'),
      false,
    );
    await pubsub.close();
  });

  test('[pubsub-t155] close() aborts the running handlers of every subscriber, but not the handler that closes', async () => {
    const pubsub = PubsubMemory.create()
      .configure({ handlerTimeoutMs: 60_000, stopTimeoutMs: 10_000 })
      .attach();
    await pubsub.connect();
    const others: AbortSignal[] = [];
    await pubsub.subscribe({ channels: 'orders.order-created', handler: honouring(others) });
    let closing: AbortSignal | undefined;
    let closed = false;
    await pubsub.subscribe({
      channels: 'orders.order-closing',
      handler: async (m) => {
        closing = m.signal;
        await pubsub.close();
        closed = true;
      },
    });
    await pubsub.publish('orders.order-created', { data: 1 });
    await testTool.until(() => others.length === 1);
    const startedAt = performance.now();
    await pubsub.publish('orders.order-closing', { data: 1 });
    await testTool.until(() => closed);
    assert.ok(performance.now() - startedAt < 1000);
    assert.equal(others[0]?.aborted, true);
    assert.ok(others[0].reason instanceof PubsubUnavailableError);
    assert.equal(closing?.aborted, false);
  });

  test('[pubsub-t156] a handler that stops its own subscription keeps its signal; the messages held after it are still handled', async () => {
    const pubsub = await open();
    const seen: [unknown, boolean][] = [];
    let release = (): void => undefined;
    const bothHeld = new Promise<void>((resolve) => {
      release = resolve;
    });
    const subscription = await pubsub.subscribe({
      channels: 'orders.order-created',
      handler: async (m) => {
        if (m.data === 1) {
          await bothHeld;
          await subscription.stop();
        }
        seen.push([m.data, m.signal.aborted]);
      },
    });
    await pubsub.publish('orders.order-created', { data: 1 });
    await pubsub.publish('orders.order-created', { data: 2 });
    release();
    await testTool.until(() => seen.length === 2);
    testMatch.same(seen, [
      [1, false],
      [2, false],
    ]);
    await pubsub.close();
  });
});

describe('data versions', () => {
  test('[pubsub-t49] publish refuses a data version that is not a positive integer', async () => {
    const pubsub = await open();
    for (const dataVersion of [0, -1, 1.5, Number.NaN]) {
      await assert.rejects(
        pubsub.publish('orders.order-created', { data: 1, dataVersion }),
        testMatch.error({ code: 'leyyo.pubsub.invalid-data-version' }),
      );
    }
  });

  test('[pubsub-t50] a message with an invalid data-version is dropped; a missing one is 1', async () => {
    const pubsub = await open();
    const lines = logger.$testCapture();
    const got: [unknown, number][] = [];
    await pubsub.subscribe({
      channels: 'orders.order-created',
      handler: (m) => {
        got.push([m.data, m.dataVersion]);
        return Promise.resolve();
      },
    });
    const wire = pubsub as unknown as {
      send(
        channel: string,
        message: { value: string; headers: Record<string, string> },
      ): Promise<void>;
    };
    for (const version of ['NaN', '0', '-1', '1.5', '']) {
      await wire.send('orders.order-created', {
        value: JSON.stringify(version),
        headers: { 'data-version': version },
      });
    }
    await wire.send('orders.order-created', { value: '"two"', headers: { 'data-version': '2' } });
    await wire.send('orders.order-created', { value: '"none"', headers: {} });
    await pubsub.drain();
    testMatch.same(got, [
      ['two', 2],
      ['none', 1],
    ]);
    assert.equal(
      lines.filter((l) => l.message === 'a pub/sub message with an invalid data-version is dropped')
        .length,
      5,
    );
  });
});

describe('channels the connection keeps', () => {
  test('[pubsub-t51] maxChannels bounds the publisher markers; publishing to many channels never grows them without end', async () => {
    const pubsub = PubsubMemory.create('few-channels').configure({ maxChannels: 2 }).attach();
    await pubsub.connect();
    for (const channel of ['devices.reading-a', 'devices.reading-b', 'devices.reading-c']) {
      await pubsub.publish(channel, { data: 1 });
    }
    // Read only: the markers are private state of the base.
    const writers = (pubsub as unknown as { _pubsubWriters: { size: number } })._pubsubWriters;
    assert.equal(writers.size, 2);
    await pubsub.close();
  });

  test('[pubsub-t52] a maxChannels out of its range is refused', () => {
    for (const maxChannels of [0, 1_000_001, 2.5]) {
      assert.throws(
        () => PubsubMemory.create('bad-channels').configure({ maxChannels }).attach(),
        DeveloperError,
      );
      pubsubs.$testReset();
    }
  });
});
