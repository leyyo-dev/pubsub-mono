import { afterAll, beforeAll, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  asl,
  callDeadline,
  callHandler,
  DeveloperError,
  messaging,
  messagingHookTool,
  sourceHooks,
  type MessagingEndpoint,
} from '@leyyo/core';
import { PubsubUnavailableError, type PubsubBase, type PubsubMessage } from '@leyyo/pubsub';

/** A connected pub/sub for the suite, with how to clean up afterwards. */
export interface PubsubSuiteTarget {
  readonly pubsub: PubsubBase;
  readonly dispose?: () => Promise<void>;
}

/** The suites set up in this process, so two set up in one millisecond still differ. */
let suiteCount = 0;

/**
 * Opens a pub/sub connection; `prefix` is made of the process id, the time the suite is defined
 * and the count of suites in this process (`t{pid}x{ms}n{count}`), so the suites of separate test
 * files and runs, and two defined in the same millisecond, keep to their own channels.
 */
export type PubsubSuiteFactory = (prefix: string) => Promise<PubsubSuiteTarget>;

/** Waits until the check passes or the time is up. */

/**
 * The behaviour every pub/sub driver must have:
 * `pubsubSuite(2, async (prefix) => ({ pubsub: ..., dispose: ... }), 10_000)`. The suite closes the
 * connection at the end, before `dispose`.
 */
export function pubsubSuite(_file: number, create: PubsubSuiteFactory, waitMs = 5000): void {
  const prefix = `t${String(process.pid)}x${String(Date.now())}n${String(++suiteCount)}`;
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

  describe(`publish and subscribe`, () => {
    test('[pubsub-t217] at-most-once wire delivery is gated before activation', async () => {
      const name = channel('activation');
      const activation = Promise.withResolvers<boolean>();
      const seen: number[] = [];
      const control: number[] = [];
      const gated = await pubsub.subscribe<number>({
        channels: name,
        activationOutcome: activation.promise,
        handler: (message) => {
          seen.push(message.data);
          return Promise.resolve();
        },
      });
      const reference = await pubsub.subscribe<number>({
        channels: name,
        handler: (message) => {
          control.push(message.data);
          return Promise.resolve();
        },
      });
      try {
        await pubsub.publish(name, { data: 1 });
        await testTool.until(() => control.length === 1, { timeoutMs: waitMs, intervalMs: 20 });
        await testTool.settle(50);
        assert.deepEqual(seen, []);
        activation.resolve(true);
        await pubsub.publish(name, { data: 2 });
        await testTool.until(() => seen.length > 0, { timeoutMs: waitMs, intervalMs: 20 });
        assert.deepEqual(seen, [2]);
      } finally {
        activation.resolve(false);
        await Promise.all([gated.stop(), reference.stop()]);
      }
    });

    test(`[pubsub-t20] delivers the data, version, headers and correlation id`, async () => {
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
      await testTool.until(() => got.length === 1, { timeoutMs: waitMs, intervalMs: 20 });
      testMatch.like(got[0], { channel: name, data: { orderId: 1 }, dataVersion: 2 });
      testMatch.like(got[0]?.headers, { tenant: 't1', 'correlation-id': 'corr-1' });
      testMatch.same(correlations, ['corr-1']);
      testMatch.same(sub.channels, [name]);
      await sub.stop();
    });

    test(`[pubsub-t21] every subscriber gets every message, in order`, async () => {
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
      await testTool.until(() => a.length === 3 && b.length === 3, {
        timeoutMs: waitMs,
        intervalMs: 20,
      });
      testMatch.same(a, [1, 2, 3]);
      testMatch.same(b, [1, 2, 3]);
      await subA.stop();
      await subB.stop();
    });

    test(`[pubsub-t22] a pattern matches one segment, or is refused without patterns`, async () => {
      if (!pubsub.hasPatterns) {
        await assert.rejects(
          pubsub.subscribe({ channels: `${prefix}.orders.*`, handler: () => Promise.resolve() }),
          testMatch.error({ code: 'leyyo.pubsub.no-patterns' }),
        );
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
      await testTool.until(() => got.length === 2, { timeoutMs: waitMs, intervalMs: 20 });
      testMatch.same(got, [channel('orders.order-placed'), channel('orders.order-sent')]);
      await sub.stop();
    });

    test(`[pubsub-t23] writes the messaging fields`, async () => {
      const name = channel('order-shipped');
      const seen: Record<string, string | number | undefined>[] = [];
      const sub = await pubsub.subscribe({
        channels: name,
        handler: () => {
          seen.push({
            system: messaging.system,
            destination: messaging.destination,
            attempt: messaging.attempt,
            source: callHandler.source,
          });
          return Promise.resolve();
        },
      });
      await pubsub.publish(name, { data: 1 });
      await testTool.until(() => seen.length === 1, { timeoutMs: waitMs, intervalMs: 20 });
      testMatch.same(seen, [{ system: pubsub.tech, destination: name, attempt: 1, source: name }]);
      await sub.stop();
    });
  });

  describe(`subscribers of the pod`, () => {
    test(`[pubsub-t236] a subscriber is listed running, with the message in hand, and is gone after its stop`, async () => {
      const name = channel('report-held');
      let release: () => void = () => undefined;
      const held = new Promise<void>((resolve) => {
        release = resolve;
      });
      let begun = 0;
      const sub = await pubsub.subscribe<number>({
        channels: name,
        handler: async () => {
          begun++;
          await held;
        },
      });
      const mine = (): readonly { channels: readonly string[] }[] =>
        pubsub.subscribers().filter((s) => s.channels.includes(name));
      try {
        testMatch.same(mine(), [{ channels: [name], status: 'running', handling: 0 }]);
        await pubsub.publish(name, { data: 1 });
        await testTool.until(() => begun === 1, { timeoutMs: waitMs, intervalMs: 20 });
        testMatch.same(mine(), [{ channels: [name], status: 'running', handling: 1 }]);
      } finally {
        release();
        await sub.stop();
      }
      assert.equal(mine().length, 0);
    });
  });

  describe(`at most once`, () => {
    test(`[pubsub-t24] a failing handler drops its message and gets the next one`, async () => {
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
      await testTool.until(() => got.length === 2, { timeoutMs: waitMs, intervalMs: 20 });
      testMatch.same(got, [1, 2]);
      await sub.stop();
    });

    test(`[pubsub-t25] nothing is kept: neither for later subscribers nor after a stop`, async () => {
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
      await testTool.until(() => live.length === 1, { timeoutMs: waitMs, intervalMs: 20 });
      testMatch.same(live, ['after']);
      testMatch.same(stopped, []);
      await sub.stop();
    });
  });

  describe(`a hook attached late`, () => {
    test(`[pubsub-t275] a hook attached after the subscribers started learns their channels and the declared ones once, and what is subscribed, read and published from then on`, async () => {
      const got: string[] = [];
      const handler = (m: PubsubMessage): Promise<void> => {
        got.push(m.channel);
        return Promise.resolve();
      };
      const created = channel('late-created');
      const paid = channel('late-paid');
      const shipped = channel('late-shipped');
      const early = await pubsub.subscribe({
        channels: created,
        reason: 'bills every order',
        handler,
      });
      pubsub.declare(shipped);
      try {
        /** What the hook was told of this connection, each time: `role target`. */
        const declared: string[] = [];
        const observed: string[] = [];
        const events: MessagingEndpoint[] = [];
        const note = (into: string[]) => (e: MessagingEndpoint) => {
          if (e.source === pubsub.name) {
            into.push(`${e.role} ${e.target}`);
            events.push(e);
          }
        };
        // The endpoints declared before it are read again from the connection.
        sourceHooks.hook({ endpointDeclared: note(declared), endpointObserved: note(observed) });
        const before = [`reader ${created}`, `writer ${shipped}`];
        await testTool.until(() => declared.length >= 2, { timeoutMs: waitMs, intervalMs: 20 });
        testMatch.same([...declared].sort(), before);
        testMatch.like(
          events.find((e) => e.role === 'reader'),
          {
            area: 'pubsub',
            tech: pubsub.tech,
            mode: 'broadcast',
            reason: 'bills every order',
            kind: 'declared',
          },
        );
        testMatch.same(observed, []);
        const late = await pubsub.subscribe({
          channels: paid,
          handler,
        });
        try {
          await pubsub.publish(created, { data: 1 });
          await pubsub.publish(created, { data: 2 });
          await pubsub.publish(paid, { data: 3 });
          await testTool.until(() => got.length === 3, { timeoutMs: waitMs, intervalMs: 20 });
          await testTool.settle(50);
        } finally {
          await late.stop();
        }
        // Each once, however often it is used.
        testMatch.same([...declared].sort(), [...before, `reader ${paid}`].sort());
        testMatch.same(
          [...observed].sort(),
          [`reader ${created}`, `reader ${paid}`, `writer ${created}`, `writer ${paid}`].sort(),
        );
        testMatch.same([...got].sort(), [created, created, paid].sort());
      } finally {
        sourceHooks.$testReset();
        messagingHookTool.$testReset();
        await early.stop();
      }
    });
  });

  describe(`checks`, () => {
    test(`[pubsub-t26] refuses bad channels and reserved headers`, async () => {
      await assert.rejects(pubsub.publish('Orders.x', { data: 1 }), DeveloperError);
      await assert.rejects(pubsub.publish('orders', { data: 1 }), DeveloperError);
      await assert.rejects(pubsub.publish(channel('*'), { data: 1 }), DeveloperError);
      await assert.rejects(
        pubsub.publish(channel('x'), { data: 1, headers: { 'Correlation-Id': 'mine' } }),
        DeveloperError,
      );
      await assert.rejects(
        pubsub.subscribe({ channels: [], handler: () => Promise.resolve() }),
        DeveloperError,
      );
      await assert.rejects(
        pubsub.subscribe({ channels: `${prefix}.a*`, handler: () => Promise.resolve() }),
        DeveloperError,
      );
    });

    test(`[pubsub-t27] answers a ping, and fails with PubsubUnavailableError once closed`, async () => {
      await pubsub.ping();
      await pubsub.close();
      await assert.rejects(pubsub.ping(), PubsubUnavailableError);
      await assert.rejects(pubsub.publish(channel('late'), { data: 1 }), PubsubUnavailableError);
      await pubsub.connect();
      assert.equal(pubsub.isConnected, true);
    });
  });

  // Before [n.4], which closes the connection of the suite.
  describe(`deadlines`, () => {
    test(`[pubsub-t243] a message with a deadline ahead arrives with its Deadline header, and its handler has the time left as the deadline of its call`, async () => {
      const name = channel('code-sent');
      const seen: (number | undefined)[] = [];
      const sub = await pubsub.subscribe({
        channels: name,
        handler: (m) => {
          seen.push(callDeadline.fromMessage(m.headers), callDeadline.remainingMs);
          return Promise.resolve();
        },
      });
      await pubsub.publish(name, { data: {}, deadline: new Date(Date.now() + 600_000) });
      await testTool.until(() => seen.length === 2, { timeoutMs: waitMs, intervalMs: 20 });
      for (const leftMs of seen) {
        assert.ok(leftMs !== undefined && leftMs > 0 && leftMs <= 600_000, String(leftMs));
      }
      await sub.stop();
    });

    test(`[pubsub-t244] a message that arrives after its deadline is not handled; the next one in time is`, async () => {
      const name = channel('code-expired');
      const got: number[] = [];
      const sub = await pubsub.subscribe<number>({
        channels: name,
        handler: (m) => {
          got.push(m.data);
          return Promise.resolve();
        },
      });
      await pubsub.publish(name, { data: 1, deadline: Date.now() - 1000 });
      // A message in time, published after it, shows that the subscriber went past the late one.
      await pubsub.publish(name, { data: 2, deadline: Date.now() + 600_000 });
      await testTool.until(() => got.length > 0, { timeoutMs: waitMs, intervalMs: 20 });
      await testTool.settle(50);
      testMatch.same(got, [2]);
      await sub.stop();
    });
  });

  describe(`iterate`, () => {
    test(`[pubsub-t28] yields the messages of its channels in order, until the signal aborts`, async () => {
      const created = channel('item-created');
      const removed = channel('item-removed');
      const controller = new AbortController();
      const events = await pubsub.iterate<number>([created, removed], {
        signal: controller.signal,
      });
      await pubsub.publish(created, { data: 1 });
      await pubsub.publish(removed, { data: 2 });
      await pubsub.publish(created, { data: 3 });
      const got: [string, number][] = [];
      const timer = setTimeout(() => {
        controller.abort();
      }, waitMs);
      for await (const message of events) {
        got.push([message.channel, message.data]);
        if (got.length === 3) {
          controller.abort();
        }
      }
      clearTimeout(timer);
      testMatch.same(got, [
        [created, 1],
        [removed, 2],
        [created, 3],
      ]);
    });

    test(`[pubsub-t29] leaving the loop stops the subscription`, async () => {
      const name = channel('item-moved');
      const events = await pubsub.iterate<number>(name);
      await pubsub.publish(name, { data: 1 });
      for await (const message of events) {
        assert.equal(message.data, 1);
        break;
      }
      await pubsub.publish(name, { data: 2 });
      await new Promise((resolve) => setTimeout(resolve, 50));
      testMatch.same(await events.next(), { value: undefined, done: true });
    });
  });

  // Last: it closes the connection of the suite.
  describe(`from a handler`, () => {
    test(`[pubsub-t30] a handler stops its own subscription without waiting for itself`, async () => {
      const name = channel('order-stopped');
      const got: number[] = [];
      const finished: number[] = [];
      const started = Date.now();
      const sub = await pubsub.subscribe<number>({
        channels: name,
        handler: async (m) => {
          got.push(m.data);
          await sub.stop();
          finished.push(Date.now() - started);
        },
      });
      await pubsub.publish(name, { data: 1 });
      await testTool.until(() => finished.length === 1, { timeoutMs: waitMs, intervalMs: 20 });
      // A stop that waited for itself would end only after stopTimeoutMs (10 s).
      assert.ok((finished[0] ?? Infinity) < 5000);
      await pubsub.publish(name, { data: 2 });
      await new Promise((resolve) => setTimeout(resolve, 50));
      testMatch.same(got, [1]);
    });

    test(`[pubsub-t31] a handler drains and closes its own connection without waiting for itself`, async () => {
      const name = channel('order-closing');
      const done: string[] = [];
      const started = Date.now();
      await pubsub.subscribe<number>({
        channels: name,
        handler: async (m) => {
          if (m.data === 1) {
            await pubsub.drain();
            done.push('drained');
            return;
          }
          await pubsub.close();
          done.push('closed');
        },
      });
      await pubsub.publish(name, { data: 1 });
      await testTool.until(() => done.length === 1, { timeoutMs: waitMs, intervalMs: 20 });
      await pubsub.publish(name, { data: 2 });
      await testTool.until(() => done.length === 2, { timeoutMs: waitMs, intervalMs: 20 });
      testMatch.same(done, ['drained', 'closed']);
      assert.ok(Date.now() - started < 5000);
      assert.equal(pubsub.isConnected, false);
    });
  });
}
