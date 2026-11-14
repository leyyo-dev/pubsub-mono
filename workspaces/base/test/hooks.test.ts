import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  messagingHookTool,
  messagingPolicyTool,
  sourceHooks,
  systemInfo,
  type MessagingPolicy,
  type SourceClosed,
  type SourceOpened,
} from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import {
  pubsubs,
  PubsubSetup,
  type PubsubHook,
  type PubsubRoot,
  type PubsubSettings,
} from '@leyyo/pubsub';
import { PubsubMemory, type PubsubMemoryOptions } from '@leyyo/pubsub/testing';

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

describe('[10.1] hooks of the pub/sub connections', () => {
  it('[10.1.1] a hook object gets opened and closed with the fields of the connection', async () => {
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
    expect(opened).toHaveLength(1);
    expect(opened[0]).toMatchObject({
      area: 'pubsub',
      tech: 'memory',
      name: 'reports',
      given: 'options',
      hasNative: false,
    });
    expect(opened[0]?.driver).toMatch(/PubsubMemory$/);
    expect(opened[0]?.sharedWith).toBeUndefined();
    expect(Date.parse(opened[0]?.openedAt ?? '')).not.toBeNaN();
    expect(closed).toHaveLength(0);

    await db.close();
    await testTool.flush();
    expect(closed).toHaveLength(1);
    expect(closed[0]).toMatchObject({ area: 'pubsub', tech: 'memory', name: 'reports' });
    expect(closed[0]?.openMs).toBeGreaterThanOrEqual(0);
    expect(Date.parse(closed[0]?.closedAt ?? '')).not.toBeNaN();
  });

  it('[10.1.6] a connection that shares a root connection names it in sharedWith', async () => {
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
    expect(opened.find((e) => e.name === 'sharing')?.sharedWith).toEqual({
      area: 'cache',
      name: 'reports',
    });
    expect(opened.find((e) => e.name === 'alone')?.sharedWith).toBeUndefined();
  });
});

describe('[10.2] endpoints', () => {
  it('[10.2.1] a subscriber declares its channels and patterns and is observed at its first message; a publisher at its first publish', async () => {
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
    expect(declared).toEqual([
      expect.objectContaining({
        area: 'pubsub',
        tech: 'memory',
        source: 'endpoints',
        role: 'reader',
        target: 'orders.order-created',
        mode: 'broadcast',
        reason: 'clears the local cache',
        kind: 'declared',
      }),
      expect.objectContaining({
        role: 'reader',
        target: 'payments.*',
        isPattern: true,
        mode: 'broadcast',
        kind: 'declared',
      }),
    ]);
    expect(declared[0]).not.toHaveProperty('isPattern');
    expect(
      observed.map((e) => {
        const { role, target } = e as { role: string; target: string };
        return `${role}:${target}`;
      }),
    ).toEqual(
      expect.arrayContaining(['reader:orders.order-created', 'writer:orders.order-created']),
    );
    expect(observed).toHaveLength(2);
    await subscription.stop();
    await db.close();
    messagingHookTool.$testReset();
  });

  it('[10.2.2] a channel or pattern given by its policy: readers and declared publishers outside it are refused, the endpoints carry it', async () => {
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
    expect(
      await testTool.rejectionCodeOf(
        db.subscribe({ channels: closed, handler: () => Promise.resolve() }),
      ),
    ).toBe('leyyo.core.messaging.not-allowed');
    expect(
      testTool.codeOf(() => {
        db.declare(closed);
      }),
    ).toBe('leyyo.core.messaging.not-allowed');
    db.declare(channel);
    const received: string[] = [];
    const subscription = await db.subscribe({
      channels: [mine],
      handler: (m) => {
        received.push(m.channel);
        return Promise.resolve();
      },
    });
    expect(subscription.channels).toEqual(['caches.*']);
    await db.publish(channel, { data: { id: 1 } });
    await db.publish(closed, { data: { id: 2 } });
    await db.drain();
    await testTool.flush();
    expect(received).toEqual(['caches.entry-changed']);
    expect(declared).toEqual([
      expect.objectContaining({ role: 'writer', target: 'caches.entry-changed', policy: channel }),
      expect.objectContaining({
        role: 'reader',
        target: 'caches.*',
        isPattern: true,
        policy: mine,
      }),
    ]);
    await subscription.stop();
    await db.close();
    messagingHookTool.$testReset();
    messagingPolicyTool.$testReset();
  });

  it('[10.2.4] a command of the hub pauses a subscriber and a resume subscribes it again; messages of the pause are lost', async () => {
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
    expect(got).toEqual([2]);
    expect(changes).toEqual([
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
