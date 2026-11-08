import { afterEach, describe, expect, it } from 'vitest';
import { asl, defineAslRules, logger } from '@leyyo/core';
import { pubsubs } from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';

afterEach(() => {
  pubsubs.$testReset();
  logger.$testReset();
});

/** A connected memory pub/sub. */
async function open(prefix?: string): Promise<PubsubMemory> {
  const setup = PubsubMemory.create();
  const pubsub = setup.configure(prefix === undefined ? {} : { channelPrefix: prefix }).attach();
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
        await new Promise((resolve) => setTimeout(resolve, 20));
        done.push(m.data);
      },
    });
    await pubsub.publish('orders.order-created', { data: 1 });
    await pubsub.close();
    expect(done).toEqual([1]);
  });
});

describe('[5.3] propagation', () => {
  it('[5.3.1] the propagated context fields reach the subscriber, in the baggage header', async () => {
    const tenant = defineAslRules<{ tenantId: string }>('test.pubsub.Tenant', {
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
    expect(seen).toEqual(['t-7']);
    const [sent] = pubsub.native.get('orders.order-created') ?? [];
    expect(sent?.headers['baggage']).toBe('test.pubsub.Tenant.tenantId=%22t-7%22');
  });
});
