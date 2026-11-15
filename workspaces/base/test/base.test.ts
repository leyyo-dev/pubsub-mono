import { afterEach, describe, expect, it, vi } from 'vitest';
import { asl, defineAslRules, HandlerTimeoutError, logger } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { pubsubEnvelope, pubsubs } from '@leyyo/pubsub';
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

describe('[5.1] prefix', () => {
  it('[5.1.1] the prefix is on the wire, never in the received channel', async () => {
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
    expect([...pubsub.native.keys()]).toEqual(['dev.orders.order-created']);
    expect(got).toEqual(['orders.order-created']);
  });
});

describe('[5.2] delivery', () => {
  it('[5.2.1] a channel matched by two entries of one subscription comes twice', async () => {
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
    expect(count).toBe(2);
  });

  it('[5.2.2] a failing handler is logged with its channel', async () => {
    const pubsub = await open();
    const lines = logger.$testCapture();
    await pubsub.subscribe({
      channels: 'orders.order-created',
      handler: () => Promise.reject(new Error('broken')),
    });
    await pubsub.publish('orders.order-created', { data: 1 });
    await pubsub.drain();
    expect(lines.map((l) => l.message)).toContain('a pub/sub message could not be handled');
  });

  it('[5.2.3] close waits for the messages already received', async () => {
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
    expect(done).toEqual([1]);
  });
});

describe('[5.3] propagation', () => {
  it('[5.3.1] the propagated context fields reach a trusting subscriber, in the baggage header', async () => {
    const tenant = defineAslRules<{ tenantId: string }>('test.pubsub.Tenant', {
      tenantId: { type: 'text', propagate: true },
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
    expect(seen).toEqual(['t-7']);
    const [sent] = pubsub.native.get('orders.order-created') ?? [];
    expect(sent?.headers['baggage']).toBe('test.pubsub.Tenant.tenantId=%22t-7%22');
  });
  it('[5.3.2] without isBaggageTrusted the baggage header is written but never read', async () => {
    const tenant = defineAslRules<{ tenantId: string }>('test.pubsub.Tenant2', {
      tenantId: { type: 'text', propagate: true },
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
    expect(seen).toEqual([undefined]);
    const [sent] = pubsub.native.get('orders.order-created') ?? [];
    expect(sent?.headers['baggage']).toBe('test.pubsub.Tenant2.tenantId=%22t-7%22');
  });
});

describe('[5.4] invalid messages', () => {
  it('[5.4.1] a message that is not JSON is logged with its size, never its payload', async () => {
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
    expect(calls).toBe(0);
    const line = lines.find((l) => l.message === 'a pub/sub message is not JSON');
    expect(line?.fields).toEqual({
      channel: 'orders.order-created',
      error: 'SyntaxError',
      sizeBytes: value.length,
    });
    expect(JSON.stringify(lines)).not.toContain('s3cr3t');
  });
});

describe('[5.5] backlog', () => {
  it('[5.5.1] a subscriber holds at most maxPending messages; more are dropped, logged once', async () => {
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
    expect(handled).toEqual([1, 2]);
    expect(
      lines.filter((l) => l.message.startsWith('a subscriber holds too many messages')),
    ).toHaveLength(1);
    await pubsub.close();
  });

  it('[5.5.2] a stop waits for the held messages at most stopTimeoutMs, then drops them', async () => {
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
    expect(performance.now() - startedAt).toBeLessThan(1000);
    expect(calls).toBe(1);
  });

  it('[5.5.3] maxPending and stopTimeoutMs out of their limits are refused', () => {
    for (const options of [{ maxPending: 0 }, { maxPending: 100_001 }, { stopTimeoutMs: -1 }]) {
      expect(() => PubsubMemory.create().configure(options).attach()).toThrow();
      pubsubs.$testReset();
    }
  });
});

describe('[5.6] envelope', () => {
  it('[5.6.1] packs headers and value; unpacks only an envelope, and only text header values', () => {
    const text = pubsubEnvelope.pack({ value: '{"a":1}', headers: { 'data-version': '2' } });
    expect(pubsubEnvelope.unpack(text)).toEqual({
      value: '{"a":1}',
      headers: { 'data-version': '2' },
    });
    expect(pubsubEnvelope.unpack('not json')).toBeUndefined();
    expect(pubsubEnvelope.unpack('{"v":1,"h":{}}')).toBeUndefined();
    expect(pubsubEnvelope.unpack('{"v":"x","h":{"a":"1","b":{"x":1},"c":2}}')).toEqual({
      value: 'x',
      headers: { a: '1' },
    });
  });
});

describe('[5.7] handler timeout', () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it('[5.7.1] a handler that ignores its signal is aborted; the next message waits for its grace, then runs', async () => {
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
    expect(signals[0]?.aborted).toBe(true);
    expect(signals[0]?.reason).toBeInstanceOf(HandlerTimeoutError);
    expect(started).toEqual([1]);
    await vi.advanceTimersByTimeAsync(400);
    // After the grace the subscriber moves on, logged as an error.
    expect(started).toEqual([1, 2]);
    expect(
      lines.some((l) => l.message.startsWith('a timed-out handler did not end within its grace')),
    ).toBe(true);
    await pubsub.close();
  });

  it('[5.7.2] a handler that honours its signal ends within the grace; the next one starts then', async () => {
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
    expect(ended).toEqual([1, 2]);
    expect(most).toBe(1);
    await pubsub.close();
  });

  it('[5.7.3] handlerTimeoutMs and handlerGraceMs out of their limits are refused', () => {
    for (const options of [
      { handlerTimeoutMs: 0 },
      { handlerTimeoutMs: 3_600_001 },
      { handlerGraceMs: -1 },
      { handlerGraceMs: 1.5 },
    ]) {
      expect(() => PubsubMemory.create().configure(options).attach()).toThrow();
      pubsubs.$testReset();
    }
  });
});

describe('[5.8] data versions', () => {
  it('[5.8.1] publish refuses a data version that is not a positive integer', async () => {
    const pubsub = await open();
    for (const dataVersion of [0, -1, 1.5, Number.NaN]) {
      await expect(
        pubsub.publish('orders.order-created', { data: 1, dataVersion }),
      ).rejects.toMatchObject({ code: 'leyyo.pubsub.invalid-data-version' });
    }
  });

  it('[5.8.2] a message with an invalid data-version is dropped; a missing one is 1', async () => {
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
    expect(got).toEqual([
      ['two', 2],
      ['none', 1],
    ]);
    expect(
      lines.filter(
        (l) => l.message === 'a pub/sub message with an invalid data-version is dropped',
      ),
    ).toHaveLength(5);
  });
});
