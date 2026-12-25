import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  config,
  connections,
  DeveloperError,
  Input,
  logger,
  Output,
  ServiceUnavailableError,
  tasks,
  testResets,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  Emit,
  emitted,
  OnChannel,
  Publisher,
  PubsubAuthenticationError,
  PubsubHost,
  PubsubQuotaError,
  pubsubs,
  PubsubTimeoutError,
  PubsubUnavailableError,
  Subscriber,
  subscribers,
} from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';
import { FlakyPubsub, RefusingPubsub } from './fixtures/flaky.ts';

afterEach(async () => {
  vi.useRealTimers();
  await subscribers.stop();
  connections.$testReset();
  subscribers.$testReset();
  pubsubs.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

describe('health checks', () => {
  // Last: its subscriber and publisher stay in the registry, bound to the connection `events`.
  test('[pubsub-t63] an optional connection that cannot open lets the start go on, fails fast, comes back and subscribes its subscribers', async () => {
    vi.useFakeTimers();
    config.load({ sources: [testTool.source()] });
    const got: unknown[] = [];
    @Subscriber({ pubsub: 'events' })
    class PriceSubscriber {
      @OnChannel('prices.price-changed')
      @Input('leyyo.core.Integer')
      @Output('undefined')
      changed(data: number): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    @Publisher({ pubsub: 'events' })
    class PricePublisher {
      @Emit('prices.price-changed')
      changed(data: unknown): Promise<void> {
        return emitted(data);
      }
    }
    const infra = testTool.infra();
    const events = FlakyPubsub.flaky('events').configure({}).optional().attach();
    events.failOpen = new PubsubUnavailableError({ connection: 'events', op: 'connect' });
    const host = new PubsubHost();
    await host.connect();
    assert.equal(subscribers.list().length, 0);
    const check = infra.checks.get('pubsub-events');
    assert.equal(check?.critical, false);
    assert.equal(check.connection?.isRequired, false);
    // The subscribers are prepared before the publishers are declared: they decide the opens.
    testMatch.same(check.connection.users, [PriceSubscriber.name, PricePublisher.name]);
    await assert.rejects(check.check(new AbortController().signal));
    await assert.rejects(
      events.publish('prices.price-changed', { data: 1 }),
      PubsubUnavailableError,
    );
    events.failOpen = undefined;
    await vi.advanceTimersByTimeAsync(1000);
    assert.equal(connections.find('pubsub', 'events')?.isUp, true);
    assert.equal(subscribers.list().length, 1);
    await events.publish('prices.price-changed', { data: 2 });
    await events.drain();
    testMatch.same(got, [2]);
    await host.close();
  });
});

describe('tasks of leyyo run', () => {
  // After pubsub-t63: its subscriber and publisher stay in the registry, bound to the connection `events`.
  test('[pubsub-t64] a task run declares the publishers but subscribes no subscriber; the connection opens on its first publish', async () => {
    config.load({ sources: [testTool.source()] });
    const got: unknown[] = [];
    @Subscriber({ pubsub: 'events' })
    class StockSubscriber {
      @OnChannel('stocks.stock-changed')
      @Input('leyyo.core.Integer')
      @Output('undefined')
      changed(data: number): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    assert.equal(StockSubscriber.name, 'StockSubscriber');
    const events = PubsubMemory.create('events').configure({ eager: false }).attach();
    const declare = vi.spyOn(events, 'declare');
    tasks.$testRequest('pubsub.replay');
    try {
      const host = new PubsubHost();
      await host.connect();
      // No subscriber is mounted in a task, so nothing opens the connection at start.
      assert.equal(events.isConnected, false);
      testMatch.same(declare.mock.calls, testMatch.someOf([['prices.price-changed']]));
      assert.equal(subscribers.list().length, 0);
      await events.publish('stocks.stock-changed', { data: 1 });
      assert.equal(events.isConnected, true);
      await events.drain();
      testMatch.same(got, []);
      await host.close();
    } finally {
      tasks.$testReset();
    }
  });
});

describe('what a failed call tells of the connection', () => {
  // After pubsub-t64: its subscribers stay in the registry, bound to the connection `events`.
  test('[pubsub-t65] a throttled or timed-out publish fails that call only; a failed ping or another error marks the connection down', async () => {
    config.load({ sources: [testTool.source()] });
    const events = RefusingPubsub.refusing('events').configure({}).optional().attach();
    const host = new PubsubHost();
    await host.connect();
    try {
      events.failSend = Object.assign(new Error('OOM'), { code: 'quota' });
      const busy = await events
        .publish('prices.price-changed', { data: 1 })
        .catch((e: unknown) => e);
      assert.ok(busy instanceof PubsubQuotaError);
      assert.equal(busy.params['$status'], 429);
      assert.ok(!(busy instanceof ServiceUnavailableError));
      events.failSend = Object.assign(new Error('timed out'), { code: 'timeout' });
      const late = await events
        .publish('prices.price-changed', { data: 1 })
        .catch((e: unknown) => e);
      assert.ok(late instanceof PubsubTimeoutError);
      assert.equal(late.params['$status'], 504);
      assert.equal(connections.find('pubsub', 'events')?.isUp, true);
      // The ping tells whether the server answers: a ping that times out is unavailable.
      await assert.rejects(events.ping(), PubsubUnavailableError);
      assert.equal(connections.find('pubsub', 'events')?.isUp, false);
    } finally {
      await host.close();
    }
  });
});

describe('the time limit of a call', () => {
  test('[pubsub-t66] a publish past callTimeoutMs fails with PubsubTimeoutError (504); the connection stays up', async () => {
    config.load({ sources: [testTool.source()] });
    const events = RefusingPubsub.refusing('events')
      .configure({ callTimeoutMs: 20 })
      .optional()
      .attach();
    const host = new PubsubHost();
    await host.connect();
    try {
      events.sendGate = new Promise(() => undefined);
      const late = await events
        .publish('prices.price-changed', { data: 1 })
        .catch((e: unknown) => e);
      assert.ok(late instanceof PubsubTimeoutError);
      assert.equal(late.params['$status'], 504);
      testMatch.like(late.params, {
        connection: 'events',
        driver: 'memory',
        op: 'publish',
        timeoutMs: 20,
      });
      assert.equal(connections.find('pubsub', 'events')?.isUp, true);
    } finally {
      events.sendGate = undefined;
      await host.close();
    }
  });

  test('[pubsub-t67] a listener that starts after its call timed out is stopped at once', async () => {
    const pubsub = RefusingPubsub.refusing('late').configure({ callTimeoutMs: 20 }).attach();
    await pubsub.connect();
    let open: () => void = () => undefined;
    pubsub.listenGate = new Promise((resolve) => {
      open = resolve;
    });
    await assert.rejects(
      pubsub.subscribe({ channels: 'prices.price-changed', handler: () => Promise.resolve() }),
      PubsubTimeoutError,
    );
    open();
    await testTool.settle(5);
    assert.equal(pubsub.running, 0);
    await pubsub.close();
  });

  test('[pubsub-t68] a ping past callTimeoutMs is PubsubUnavailableError: the server does not answer', async () => {
    const pubsub = RefusingPubsub.refusing('pinged').configure({ callTimeoutMs: 20 }).attach();
    await pubsub.connect();
    await pubsub.ping();
    pubsub.sendGate = new Promise(() => undefined);
    await assert.rejects(pubsub.ping(), PubsubUnavailableError);
    pubsub.sendGate = undefined;
    await pubsub.close();
  });

  test('[pubsub-t69] an open past callTimeoutMs fails with PubsubTimeoutError; the open that ends later leaves the connection open', async () => {
    const pubsub = RefusingPubsub.refusing('slow-open').configure({ callTimeoutMs: 20 }).attach();
    let open: () => void = () => undefined;
    pubsub.openGate = new Promise((resolve) => {
      open = resolve;
    });
    await assert.rejects(pubsub.connect(), PubsubTimeoutError);
    assert.equal(pubsub.isConnected, false);
    open();
    await testTool.settle(5);
    assert.equal(pubsub.isConnected, true);
    await pubsub.close();
  });

  test('[pubsub-t285] the signal of a subscribe cancels its setup only: aborted later, the subscriber still gets its messages', async () => {
    const pubsub = RefusingPubsub.refusing('later-abort').configure({}).attach();
    await pubsub.connect();
    const controller = new AbortController();
    const got: number[] = [];
    const subscription = await pubsub.subscribe<number>({
      channels: 'prices.price-changed',
      signal: controller.signal,
      handler: (m) => {
        got.push(m.data);
        return Promise.resolve();
      },
    });
    controller.abort();
    await pubsub.publish('prices.price-changed', { data: 1 });
    await testTool.settle(5);
    assert.deepEqual(got, [1]);
    await subscription.stop();
    await pubsub.close();
  });

  test('[pubsub-t280] after an open that never ends was given up, by callTimeoutMs or by the signal of the caller, a connect after the time a late open has aborts it and opens anew', async () => {
    const pubsub = RefusingPubsub.refusing('hung-open').configure({ callTimeoutMs: 20 }).attach();
    const hung = new Promise<void>(() => undefined);
    pubsub.openGate = hung;
    await assert.rejects(pubsub.connect(), PubsubTimeoutError);
    // Given up by its caller only: the open itself may still end (pubsub-t69).
    assert.equal(pubsub.openSignals[0]?.aborted, false);
    await testTool.settle(25);
    const caller = new AbortController();
    const second = pubsub.connect(caller.signal);
    caller.abort();
    const error = await testTool.rejectionOf(second);
    assert.ok(error instanceof PubsubUnavailableError);
    testMatch.like(error.params, { connection: 'hung-open', reason: 'aborted' });
    const aborted = (): unknown[] => pubsub.openSignals.map((o) => o?.aborted);
    assert.deepEqual(aborted(), [true, false]);
    pubsub.openGate = undefined;
    await testTool.settle(25);
    await pubsub.connect();
    assert.equal(pubsub.isConnected, true);
    assert.equal(pubsub.opensBegun, 3);
    assert.deepEqual(aborted(), [true, true, false]);
    await pubsub.close();
  });

  test('[pubsub-t281] an open the core gave up at its deadline is joined by a try soon after, and aborted by a later one, which opens the connection', async () => {
    config.load({ sources: [testTool.source({ CONNECTIONS_OPEN_TIMEOUT_MS: '30' })] });
    const pubsub = RefusingPubsub.refusing('events')
      .configure({ callTimeoutMs: 200 })
      .optional()
      .attach();
    pubsub.openGate = new Promise<void>(() => undefined);
    const host = new PubsubHost();
    await host.connect();
    await assert.rejects(
      pubsub.publish('prices.price-changed', { data: 1 }),
      ServiceUnavailableError,
    );
    assert.equal(pubsub.opensBegun, 1);
    pubsub.openGate = undefined;
    // What the core calls when it tries the connection again.
    await assert.rejects(connections.probe(pubsub), PubsubTimeoutError);
    assert.equal(pubsub.opensBegun, 1);
    await testTool.settle(20);
    await connections.probe(pubsub);
    assert.equal(pubsub.isConnected, true);
    assert.equal(pubsub.openSignals[0]?.aborted, true);
    await host.close();
  });

  test('[pubsub-t70] callTimeoutMs 0 turns the limit off; a value out of its range is refused', async () => {
    const pubsub = RefusingPubsub.refusing('unbounded').configure({ callTimeoutMs: 0 }).attach();
    await pubsub.connect();
    let open: () => void = () => undefined;
    pubsub.sendGate = new Promise((resolve) => {
      open = resolve;
    });
    const publishing = pubsub.publish('prices.price-changed', { data: 1 });
    await testTool.settle(30);
    open();
    await publishing;
    await pubsub.close();
    for (const callTimeoutMs of [-1, 3_600_001, 1.5]) {
      assert.throws(
        () => PubsubMemory.create('bad-limit').configure({ callTimeoutMs }).attach(),
        DeveloperError,
      );
      pubsubs.$testReset();
    }
  });

  test('[pubsub-t71] refused credentials or grants fail the call with PubsubAuthenticationError; the connection stays up', async () => {
    config.load({ sources: [testTool.source()] });
    const events = RefusingPubsub.refusing('events').configure({}).optional().attach();
    const host = new PubsubHost();
    await host.connect();
    try {
      events.failSend = Object.assign(new Error('NOPERM'), { code: 'auth' });
      const refused = await events
        .publish('prices.price-changed', { data: 1 })
        .catch((e: unknown) => e);
      assert.ok(refused instanceof PubsubAuthenticationError);
      assert.ok(!(refused instanceof ServiceUnavailableError));
      assert.equal(connections.find('pubsub', 'events')?.isUp, true);
    } finally {
      events.failSend = undefined;
      await host.close();
    }
  });
  test('[pubsub-t72] a close whose connection never closes ends within callTimeoutMs and says so once', async () => {
    const lines = logger.$testCapture();
    try {
      const pubsub = RefusingPubsub.refusing('stuck-close')
        .configure({ callTimeoutMs: 30 })
        .attach();
      await pubsub.connect();
      pubsub.closeGate = new Promise(() => undefined);
      const started = Date.now();
      await pubsub.close();
      assert.ok(Date.now() - started < 1000);
      assert.equal(pubsub.isConnected, false);
      assert.equal(
        lines.filter((l) =>
          l.message.startsWith('a pub/sub connection did not close within callTimeoutMs'),
        ).length,
        1,
      );
    } finally {
      logger.$testReset();
    }
  });
  test('[pubsub-t227] with callTimeoutMs 0 a plain close waits for the connection to close, without a limit', async () => {
    const pubsub = RefusingPubsub.refusing('unbounded-close')
      .configure({ callTimeoutMs: 0 })
      .attach();
    await pubsub.connect();
    const gate = Promise.withResolvers<undefined>();
    pubsub.closeGate = gate.promise;
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
    let isClosed = false;
    const closing = pubsub.close().then(() => {
      isClosed = true;
    });
    await vi.advanceTimersByTimeAsync(3_600_000);
    assert.equal(isClosed, false);
    assert.equal(pubsub.closeSignal?.aborted, false);
    gate.resolve(undefined);
    await closing;
    assert.equal(isClosed, true);
  });
  test('[pubsub-t228] a close budget bounds a close with callTimeoutMs 0 and aborts the driver with PubsubTimeoutError', async () => {
    const lines = logger.$testCapture();
    try {
      const pubsub = RefusingPubsub.refusing('budget-close')
        .configure({ callTimeoutMs: 0 })
        .attach();
      await pubsub.connect();
      pubsub.closeGate = new Promise(() => undefined);
      await pubsub.close(60);
      assert.equal(pubsub.isConnected, false);
      assert.ok(pubsub.closeSignal?.reason instanceof PubsubTimeoutError);
      assert.equal(
        lines.filter((l) =>
          l.message.startsWith('a pub/sub connection did not close within callTimeoutMs'),
        ).length,
        1,
      );
    } finally {
      logger.$testReset();
    }
  });
});

describe('the subscribers in the health check', () => {
  test('[pubsub-t234] the check lists the subscribers; one whose subscriptions were lost makes it DOWN', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    // `events`: the subscriber of an earlier test stays bound to it.
    const pubsub = PubsubMemory.create('events').configure({}).attach();
    const host = new PubsubHost();
    await host.connect();
    try {
      const sub = await pubsub.subscribe({
        channels: 'stocks.stock-counted',
        handler: () => Promise.resolve(),
      });
      const check = infra.checks.get('pubsub-events');
      assert.equal(check?.critical, false);
      // The subscribers of the tests before run on this connection too; this one is looked at.
      const read = async (): Promise<{ status: string; mine: unknown[] }> => {
        const result = (await check.check(new AbortController().signal)) as {
          status: string;
          details: { subscribers: { channels: string[] }[] };
        };
        return {
          status: result.status,
          mine: result.details.subscribers.filter((s) =>
            s.channels.includes('stocks.stock-counted'),
          ),
        };
      };
      testMatch.same(await read(), {
        status: 'UP',
        mine: [{ channels: ['stocks.stock-counted'], status: 'running', handling: 0 }],
      });
      pubsub.$testEnd('stocks.stock-counted');
      testMatch.same(await read(), {
        status: 'DOWN',
        mine: [{ channels: ['stocks.stock-counted'], status: 'down', handling: 0 }],
      });
      await sub.stop();
      testMatch.like(await read(), { status: 'UP', mine: [] });
    } finally {
      await host.close();
    }
  });
});
