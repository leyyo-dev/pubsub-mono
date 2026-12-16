import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  logger,
  messagingCommandTool,
  messagingHookTool,
  messagingPolicyTool,
  sourceHooks,
  systemInfo,
  type MessagingPolicy,
  type SourceClosed,
  type SourceOpened,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  pubsubs,
  PubsubSetup,
  type PubsubHook,
  type PubsubRoot,
  type PubsubSettings,
} from '@leyyo/pubsub';
import { PubsubMemory, type PubsubMemoryOptions } from '@leyyo/pubsub/testing';
import { RefusingPubsub } from './fixtures/flaky.ts';

/** A memory connection built on another repo's driver: it looks for a root connection to share. */
class SharingMemory extends PubsubMemory {
  private readonly _roots: readonly PubsubRoot[];

  static share(
    name: string,
    roots: readonly PubsubRoot[],
  ): PubsubSetup<SharingMemory, PubsubMemoryOptions> {
    return new PubsubSetup<SharingMemory, PubsubMemoryOptions>(
      name,
      (settings, n) => new SharingMemory(n, settings, roots),
      undefined,
    );
  }

  protected constructor(
    name: string,
    settings: PubsubSettings<PubsubMemoryOptions, PubsubMemoryOptions>,
    roots: readonly PubsubRoot[],
  ) {
    super(name, settings);
    this._roots = roots;
  }

  protected override open(): Promise<void> {
    const own: PubsubRoot = {
      name: this.name,
      $leyyo: { options: () => ({ host: 'db' }), library: undefined },
    };
    this.shareOf(own, this._roots, 'cache');
    return super.open();
  }
}

afterEach(() => {
  pubsubs.$testReset();
  sourceHooks.$testReset();
  vi.restoreAllMocks();
});

describe('hooks of the pub/sub connections', () => {
  test('[pubsub-t73] a hook object gets opened and closed with the fields of the connection', async () => {
    const opened: SourceOpened[] = [];
    const closed: SourceClosed[] = [];
    const hook: PubsubHook = {
      opened: (e) => {
        opened.push(e);
      },
      closed: (e) => {
        closed.push(e);
      },
    };
    pubsubs.hook(hook);
    const db = PubsubMemory.create('reports').configure({}).attach();
    await db.connect();
    await testTool.flush();
    assert.equal(opened.length, 1);
    testMatch.like(opened[0], {
      area: 'pubsub',
      tech: 'memory',
      name: 'reports',
      given: 'options',
      hasNative: false,
    });
    assert.match(opened[0]?.driver ?? '', /PubsubMemory$/);
    assert.equal(opened[0]?.sharedWith, undefined);
    assert.ok(!Number.isNaN(Date.parse(opened[0]?.openedAt ?? '')));
    assert.equal(closed.length, 0);

    await db.close();
    await testTool.flush();
    assert.equal(closed.length, 1);
    testMatch.like(closed[0], { area: 'pubsub', tech: 'memory', name: 'reports' });
    assert.ok((closed[0]?.openMs ?? NaN) >= 0);
    assert.ok(!Number.isNaN(Date.parse(closed[0]?.closedAt ?? '')));
  });

  test('[pubsub-t74] a connection that shares a root connection names it in sharedWith', async () => {
    const opened: SourceOpened[] = [];
    pubsubs.hook({ opened: (e) => void opened.push(e) });
    const root: PubsubRoot = {
      name: 'reports',
      $leyyo: { options: () => ({ host: 'db' }), library: undefined },
    };
    const other: PubsubRoot = {
      name: 'other',
      $leyyo: { options: () => ({ host: 'elsewhere' }), library: undefined },
    };
    const sharing = SharingMemory.share('sharing', [other, root]).configure({}).attach();
    const alone = SharingMemory.share('alone', [other]).configure({}).attach();
    await sharing.connect();
    await alone.connect();
    await testTool.flush();
    testMatch.same(opened.find((e) => e.name === 'sharing')?.sharedWith, {
      area: 'cache',
      name: 'reports',
    });
    assert.equal(opened.find((e) => e.name === 'alone')?.sharedWith, undefined);
  });
});

describe('endpoints', () => {
  test('[pubsub-t75] a subscriber declares its channels and patterns and is observed at its first message; a publisher at its first publish', async () => {
    const declared: object[] = [];
    const observed: object[] = [];
    pubsubs.hook({
      endpointDeclared: (e) => void declared.push(e),
      endpointObserved: (e) => void observed.push(e),
    });
    const db = PubsubMemory.create('endpoints').configure({}).attach();
    await db.connect();
    const subscription = await db.subscribe({
      channels: ['orders.order-created', 'payments.*'],
      reason: 'clears the local cache',
      handler: () => Promise.resolve(),
    });
    await db.publish('orders.order-created', { data: { id: 1 } });
    await db.publish('orders.order-created', { data: { id: 2 } });
    await db.drain();
    await testTool.flush();
    testMatch.like(declared, [
      {
        area: 'pubsub',
        tech: 'memory',
        source: 'endpoints',
        role: 'reader',
        target: 'orders.order-created',
        mode: 'broadcast',
        reason: 'clears the local cache',
        kind: 'declared',
      },
      {
        role: 'reader',
        target: 'payments.*',
        isPattern: true,
        mode: 'broadcast',
        kind: 'declared',
      },
    ]);
    assert.ok(!('isPattern' in (declared[0] ?? {})));
    testMatch.same(
      observed.map((e) => {
        const { role, target } = e as { role: string; target: string };
        return `${role}:${target}`;
      }),
      testMatch.someOf(['reader:orders.order-created', 'writer:orders.order-created']),
    );
    assert.equal(observed.length, 2);
    await subscription.stop();
    await db.close();
    messagingHookTool.$testReset();
  });

  test('[pubsub-t76] a channel or pattern given by its policy: readers and declared publishers outside it are refused, the endpoints carry it', async () => {
    const declared: object[] = [];
    pubsubs.hook({ endpointDeclared: (e) => void declared.push(e) });
    const self = systemInfo.serviceName ?? 'unknown';
    const closed: MessagingPolicy = {
      target: 'orders.order-created',
      owner: 'order-service',
      access: { readers: ['billing-service'], writers: [] },
    };
    const mine: MessagingPolicy = { target: 'caches.*', owner: self, category: 'cache' };
    const channel: MessagingPolicy = { target: 'caches.entry-changed', owner: self };
    const db = PubsubMemory.create('policies').configure({}).attach();
    await db.connect();
    assert.equal(
      await testTool.rejectionCodeOf(
        db.subscribe({ channels: closed, handler: () => Promise.resolve() }),
      ),
      'leyyo.core.messaging.not-allowed',
    );
    assert.equal(
      testTool.codeOf(() => {
        db.declare(closed);
      }),
      'leyyo.core.messaging.not-allowed',
    );
    db.declare(channel);
    const received: string[] = [];
    const subscription = await db.subscribe({
      channels: [mine],
      handler: (m) => {
        received.push(m.channel);
        return Promise.resolve();
      },
    });
    testMatch.same(subscription.channels, ['caches.*']);
    await db.publish(channel, { data: { id: 1 } });
    await db.publish(closed, { data: { id: 2 } });
    await db.drain();
    await testTool.flush();
    testMatch.same(received, ['caches.entry-changed']);
    testMatch.like(declared, [
      { role: 'writer', target: 'caches.entry-changed', policy: channel },
      {
        role: 'reader',
        target: 'caches.*',
        isPattern: true,
        policy: mine,
      },
    ]);
    await subscription.stop();
    await db.close();
    messagingHookTool.$testReset();
    messagingPolicyTool.$testReset();
  });

  test('[pubsub-t77] a command of the hub pauses a subscriber and a resume subscribes it again; messages of the pause are lost', async () => {
    const changes: string[] = [];
    pubsubs.hook({
      endpointPaused: (e) => void changes.push(`paused ${e.target} ${e.change?.reason ?? ''}`),
      endpointResumed: (e) => void changes.push(`resumed ${e.target} ${e.change?.by ?? ''}`),
    });
    const db = PubsubMemory.create('pausing').configure({}).attach();
    await db.connect();
    const got: number[] = [];
    const subscription = await db.subscribe({
      channels: ['orders.order-created', 'payments.*'],
      handler: (message) => {
        got.push((message.data as { id: number }).id);
        return Promise.resolve();
      },
    });
    await db.$leyyo.pauseReaders({ target: 'payments.*', reason: 'downstream is down' });
    await db.$leyyo.pauseReaders({ target: 'payments.*' });
    await db.publish('orders.order-created', { data: { id: 1 } });
    await db.drain();
    await db.$leyyo.resumeReaders({ source: 'another-pubsub' });
    await db.$leyyo.resumeReaders({ source: 'pausing', by: 'ops' });
    await db.publish('orders.order-created', { data: { id: 2 } });
    await db.drain();
    await testTool.flush();
    testMatch.same(got, [2]);
    testMatch.same(changes, [
      'paused orders.order-created downstream is down',
      'paused payments.* downstream is down',
      'resumed orders.order-created ops',
      'resumed payments.* ops',
    ]);
    await subscription.stop();
    await db.close();
    messagingHookTool.$testReset();
  });
});

describe('pause and resume while subscribers start', () => {
  test('[pubsub-t78] a resume that cannot start is logged and keeps that subscriber paused; the others still resume', async () => {
    const pubsub = RefusingPubsub.refusing('resuming').configure({}).attach();
    await pubsub.connect();
    const got: string[] = [];
    for (const channel of ['orders.order-created', 'payments.payment-made']) {
      await pubsub.subscribe({
        channels: channel,
        handler: (message) => {
          got.push(message.channel);
          return Promise.resolve();
        },
      });
    }
    await pubsub.$leyyo.pauseReaders({ source: 'resuming' });
    // Only the first start of the resume fails.
    pubsub.failListens = 1;
    await pubsub.$leyyo.resumeReaders({ source: 'resuming' });
    await pubsub.publish('orders.order-created', { data: 1 });
    await pubsub.publish('payments.payment-made', { data: 2 });
    await pubsub.drain();
    testMatch.same(got, ['payments.payment-made']);
    await pubsub.$leyyo.resumeReaders({ source: 'resuming' });
    await pubsub.publish('orders.order-created', { data: 3 });
    await pubsub.drain();
    testMatch.same(got, ['payments.payment-made', 'orders.order-created']);
    await pubsub.close();
  });

  test('[pubsub-t79] a pause that comes while a subscriber starts reaches it: the new listener is stopped', async () => {
    const pubsub = RefusingPubsub.refusing('starting').configure({}).attach();
    await pubsub.connect();
    let open: () => void = () => undefined;
    pubsub.listenGate = new Promise((resolve) => {
      open = resolve;
    });
    const subscribing = pubsub.subscribe({
      channels: 'orders.order-created',
      handler: () => Promise.resolve(),
    });
    await testTool.settle(5);
    await pubsub.$leyyo.pauseReaders({ source: 'starting' });
    open();
    await subscribing;
    assert.equal(pubsub.running, 0);
    pubsub.listenGate = undefined;
    await pubsub.$leyyo.resumeReaders({ source: 'starting' });
    assert.equal(pubsub.running, 1);
    await pubsub.close();
  });

  test('[pubsub-t80] a resume that cannot start is tried again in the background until the subscriber listens', async () => {
    const pubsub = RefusingPubsub.refusing('resume-retry').configure({}).attach();
    await pubsub.connect();
    await pubsub.subscribe({ channels: 'orders.order-created', handler: () => Promise.resolve() });
    await pubsub.$leyyo.pauseReaders({ source: 'resume-retry' });
    assert.equal(pubsub.running, 0);
    // The resume and the first try in the background fail.
    pubsub.failListens = 2;
    const lines = logger.$testCapture();
    vi.useFakeTimers();
    try {
      await pubsub.$leyyo.resumeReaders({ source: 'resume-retry' });
      assert.equal(pubsub.running, 0);
      // No other resume comes: the waits of the tries (about 1 s, then 2 s) start it.
      await vi.advanceTimersByTimeAsync(5_000);
      assert.equal(pubsub.running, 1);
      assert.equal(pubsub.failListens, 0);
      assert.equal(
        lines.filter((l) => l.message === 'a paused subscriber could not start again; trying later')
          .length,
        2,
      );
    } finally {
      vi.useRealTimers();
      logger.$testReset();
    }
    await pubsub.close();
    assert.equal(pubsub.running, 0);
  });
});

describe('the subscribers of the pod while paused', () => {
  test('[pubsub-t235] a subscriber is starting, then running; paused by the hub it is not down; a failed resume is down until it listens', async () => {
    const pubsub = RefusingPubsub.refusing('states').configure({}).attach();
    await pubsub.connect();
    const status = (): string[] => pubsub.subscribers().map((s) => s.status);
    let open: () => void = () => undefined;
    pubsub.listenGate = new Promise((resolve) => {
      open = resolve;
    });
    const subscribing = pubsub.subscribe({
      channels: 'orders.order-created',
      handler: () => Promise.resolve(),
    });
    await testTool.settle(5);
    testMatch.same(pubsub.subscribers(), [
      { channels: ['orders.order-created'], status: 'starting', handling: 0 },
    ]);
    open();
    await subscribing;
    pubsub.listenGate = undefined;
    testMatch.same(status(), ['running']);
    // Through the hub's tool, which keeps the pause: a pause holds it.
    await messagingCommandTool.$leyyo.pause('pubsub', { source: 'states' });
    testMatch.same(status(), ['paused']);
    // The resume and the first try in the background fail.
    pubsub.failListens = 2;
    vi.useFakeTimers();
    try {
      await messagingCommandTool.$leyyo.resume('pubsub', { source: 'states' });
      // Paused with no pause holding it: it should take messages and does not.
      testMatch.same(status(), ['down']);
      await vi.advanceTimersByTimeAsync(5_000);
      testMatch.same(status(), ['running']);
    } finally {
      vi.useRealTimers();
    }
    await pubsub.close();
    testMatch.same(status(), []);
    messagingCommandTool.$testReset();
  });
});

describe('hooks beside the work', () => {
  test('[pubsub-t208] a hook runs after the work, never awaited by it; a failing hook is logged and dropped', async () => {
    const lines = logger.$testCapture();
    let release = (): void => undefined;
    const opened: string[] = [];
    pubsubs.hook({
      opened: (e) =>
        new Promise<void>((resolve) => {
          release = () => {
            opened.push(e.name);
            resolve();
          };
        }),
    });
    pubsubs.hook({ opened: () => Promise.reject(new Error('the registry is down')) });
    const db = PubsubMemory.create('beside').configure({}).attach();
    // The open ends while the first hook still waits and the second one failed.
    await db.connect();
    assert.equal(db.isConnected, true);
    await db.publish('orders.order-created', { data: 1 });
    await testTool.flush();
    testMatch.same(opened, []);
    release();
    await testTool.flush();
    testMatch.same(opened, ['beside']);
    assert.equal(lines.filter((l) => l.message === 'a hook failed').length, 1);
    await db.close();
    logger.$testReset();
  });
});
