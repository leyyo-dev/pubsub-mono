import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { asl, DeveloperError, messaging } from '@leyyo/core';
import { PubsubUnavailableError, type PubsubBase, type PubsubMessage } from '@leyyo/pubsub';

/** A connected pub/sub for the suite, with how to clean up afterwards. */
export interface PubsubSuiteTarget {
  readonly pubsub: PubsubBase;
  readonly dispose?: () => Promise<void>;
}

/** Opens a pub/sub connection; `prefix` is unique per call, so suites never share channels. */
export type PubsubSuiteFactory = (prefix: string) => Promise<PubsubSuiteTarget>;

/** Waits until the check passes or the time is up. */
async function until(check: () => boolean, timeoutMs: number): Promise<void> {
  const end = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() > end) {
      throw new Error('timed out');
    }
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

/**
 * The behaviour every pub/sub driver must have:
 * `pubsubSuite(2, async (prefix) => ({ pubsub: ..., dispose: ... }), 10_000)`. The suite closes the
 * connection at the end, before `dispose`.
 */
export function pubsubSuite(file: number, create: PubsubSuiteFactory, waitMs = 5000): void {
  const n = String(file);
  const prefix = `t${String(process.pid)}x${String(Date.now())}`;
  const channel = (name: string): string => `${prefix}.${name}`;
  let target: PubsubSuiteTarget | undefined;
  let pubsub: PubsubBase;

  beforeAll(async () => {
    target = await create(prefix);
    pubsub = target.pubsub;
  });

  afterAll(async () => {
    if (target === undefined) {
      return;
    }
    await pubsub.close();
    await target.dispose?.();
  });

  describe(`[${n}.1] publish and subscribe`, () => {
    it(`[${n}.1.1] delivers the data, version, headers and correlation id`, async () => {
      const name = channel('order-created');
      const got: PubsubMessage<{ orderId: number }>[] = [];
      const correlations: (string | undefined)[] = [];
      const sub = await pubsub.subscribe<{ orderId: number }>({
        channels: name,
        handler: (m) => {
          got.push(m);
          correlations.push(asl.correlationId);
          return Promise.resolve();
        },
      });
      await asl.run(
        'test',
        () =>
          pubsub.publish(name, { data: { orderId: 1 }, dataVersion: 2, headers: { tenant: 't1' } }),
        { correlationId: 'corr-1' },
      );
      await until(() => got.length === 1, waitMs);
      expect(got[0]).toMatchObject({ channel: name, data: { orderId: 1 }, dataVersion: 2 });
      expect(got[0]?.headers).toMatchObject({ tenant: 't1', 'correlation-id': 'corr-1' });
      expect(correlations).toEqual(['corr-1']);
      expect(sub.channels).toEqual([name]);
      await sub.stop();
    });

    it(`[${n}.1.2] every subscriber gets every message, in order`, async () => {
      const name = channel('order-paid');
      const a: number[] = [];
      const b: number[] = [];
      const subA = await pubsub.subscribe<number>({
        channels: name,
        handler: async (m) => {
          // A slow handler still sees the messages in the order they came.
          await new Promise((resolve) => setTimeout(resolve, 3 - m.data));
          a.push(m.data);
        },
      });
      const subB = await pubsub.subscribe<number>({
        channels: name,
        handler: (m) => {
          b.push(m.data);
          return Promise.resolve();
        },
      });
      for (const data of [1, 2, 3]) {
        await pubsub.publish(name, { data });
      }
      await until(() => a.length === 3 && b.length === 3, waitMs);
      expect(a).toEqual([1, 2, 3]);
      expect(b).toEqual([1, 2, 3]);
      await subA.stop();
      await subB.stop();
    });

    it(`[${n}.1.3] a pattern matches one segment, or is refused without patterns`, async () => {
      if (!pubsub.hasPatterns) {
        await expect(
          pubsub.subscribe({ channels: `${prefix}.orders.*`, handler: () => Promise.resolve() }),
        ).rejects.toThrow(expect.objectContaining({ code: 'leyyo.pubsub.no-patterns' }));
        return;
      }
      const got: string[] = [];
      const sub = await pubsub.subscribe({
        channels: `${prefix}.orders.*`,
        handler: (m) => {
          got.push(m.channel);
          return Promise.resolve();
        },
      });
      await pubsub.publish(channel('orders.order-placed'), { data: 1 });
      await pubsub.publish(channel('orders.order-placed.late'), { data: 2 });
      await pubsub.publish(channel('payments.order-placed'), { data: 3 });
      await pubsub.publish(channel('orders.order-sent'), { data: 4 });
      await until(() => got.length === 2, waitMs);
      expect(got).toEqual([channel('orders.order-placed'), channel('orders.order-sent')]);
      await sub.stop();
    });

    it(`[${n}.1.4] writes the messaging fields`, async () => {
      const name = channel('order-shipped');
      const seen: Record<string, string | number | undefined>[] = [];
      const sub = await pubsub.subscribe({
        channels: name,
        handler: () => {
          seen.push({
            system: messaging.system,
            destination: messaging.destination,
            attempt: messaging.attempt,
          });
          return Promise.resolve();
        },
      });
      await pubsub.publish(name, { data: 1 });
      await until(() => seen.length === 1, waitMs);
      expect(seen).toEqual([{ system: pubsub.tech, destination: name, attempt: 1 }]);
      await sub.stop();
    });
  });

  describe(`[${n}.2] at most once`, () => {
    it(`[${n}.2.1] a failing handler drops its message and gets the next one`, async () => {
      const name = channel('order-failed');
      const got: number[] = [];
      const sub = await pubsub.subscribe<number>({
        channels: name,
        handler: (m) => {
          got.push(m.data);
          return m.data === 1 ? Promise.reject(new Error('broken')) : Promise.resolve();
        },
      });
      await pubsub.publish(name, { data: 1 });
      await pubsub.publish(name, { data: 2 });
      await until(() => got.length === 2, waitMs);
      expect(got).toEqual([1, 2]);
      await sub.stop();
    });

    it(`[${n}.2.2] nothing is kept: neither for later subscribers nor after a stop`, async () => {
      const name = channel('stock-changed');
      await pubsub.publish(name, { data: 'before' });
      const stopped: string[] = [];
      const live: string[] = [];
      const early = await pubsub.subscribe<string>({
        channels: name,
        handler: (m) => {
          stopped.push(m.data);
          return Promise.resolve();
        },
      });
      const sub = await pubsub.subscribe<string>({
        channels: name,
        handler: (m) => {
          live.push(m.data);
          return Promise.resolve();
        },
      });
      await early.stop();
      await pubsub.publish(name, { data: 'after' });
      await until(() => live.length === 1, waitMs);
      expect(live).toEqual(['after']);
      expect(stopped).toEqual([]);
      await sub.stop();
    });
  });

  describe(`[${n}.3] checks`, () => {
    it(`[${n}.3.1] refuses bad channels and reserved headers`, async () => {
      await expect(pubsub.publish('Orders.x', { data: 1 })).rejects.toThrow(DeveloperError);
      await expect(pubsub.publish('orders', { data: 1 })).rejects.toThrow(DeveloperError);
      await expect(pubsub.publish(channel('*'), { data: 1 })).rejects.toThrow(DeveloperError);
      await expect(
        pubsub.publish(channel('x'), { data: 1, headers: { 'Correlation-Id': 'mine' } }),
      ).rejects.toThrow(DeveloperError);
      await expect(
        pubsub.subscribe({ channels: [], handler: () => Promise.resolve() }),
      ).rejects.toThrow(DeveloperError);
      await expect(
        pubsub.subscribe({ channels: `${prefix}.a*`, handler: () => Promise.resolve() }),
      ).rejects.toThrow(DeveloperError);
    });

    it(`[${n}.3.2] answers a ping, and fails with PubsubUnavailableError once closed`, async () => {
      await pubsub.ping();
      await pubsub.close();
      await expect(pubsub.ping()).rejects.toThrow(PubsubUnavailableError);
      await expect(pubsub.publish(channel('late'), { data: 1 })).rejects.toThrow(
        PubsubUnavailableError,
      );
      await pubsub.connect();
      expect(pubsub.isConnected).toBe(true);
    });
  });
}
