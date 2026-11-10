import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  DeveloperError,
  HookSet,
  messagingHookTool,
  messagingPolicyTool,
  sourceHooks,
  systemInfo,
  type HookTransport,
  type MessagingPolicy,
  type SourceClosed,
  type SourceOpened,
} from '@leyyo/core';
import {
  pubsubs,
  PubsubSetup,
  type PubsubHook,
  type PubsubRoot,
  type PubsubSettings,
} from '@leyyo/pubsub';
import { PubsubMemory, type PubsubMemoryOptions } from '@leyyo/pubsub/testing';

/** Lets the hooks, which run after the work without being awaited, finish. */
const flush = (): Promise<void> => new Promise((resolve) => setImmediate(resolve));

/** A transport that keeps what it was sent. */
function recordingTransport(sent: { channel: string; data: object }[]): HookTransport {
  return {
    send: (channel, data) => {
      sent.push({ channel, data });
      return Promise.resolve();
    },
    request: () => Promise.reject(new Error('not used')),
    consume: () => Promise.resolve(() => Promise.resolve()),
  };
}

/** The `code` of the developer error `call` throws. */
function codeOf(call: () => unknown): string | undefined {
  try {
    call();
  } catch (e) {
    return e instanceof DeveloperError ? e.code : undefined;
  }
  return undefined;
}

/** A hook that keeps the names of the connections it was told about, per event. */
function recordingHook(events: string[]): PubsubHook {
  return {
    opened: (e) => void events.push(`opened:${e.name}`),
    closed: (e) => void events.push(`closed:${e.name}`),
  };
}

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
    await flush();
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
    await flush();
    expect(closed).toHaveLength(1);
    expect(closed[0]).toMatchObject({ area: 'pubsub', tech: 'memory', name: 'reports' });
    expect(closed[0]?.openMs).toBeGreaterThanOrEqual(0);
    expect(Date.parse(closed[0]?.closedAt ?? '')).not.toBeNaN();
  });

  it('[10.1.2] a transport gets the events on pubsub.opened and pubsub.closed', async () => {
    const sent: { channel: string; data: object }[] = [];
    pubsubs.hook(recordingTransport(sent));
    const db = PubsubMemory.create().configure({}).attach();
    await db.connect();
    await db.close();
    await flush();
    expect(sent.map((s) => s.channel)).toEqual(['pubsub.opened', 'pubsub.closed']);
    expect(sent[0]?.data).toMatchObject({ area: 'pubsub', tech: 'memory', name: 'main' });
    expect(sent[1]?.data).toMatchObject({ area: 'pubsub', tech: 'memory', name: 'main' });
  });

  it('[10.1.3] without a hook nothing is built', async () => {
    const real = Object.getOwnPropertyDescriptor(HookSet.prototype, '$leyyo');
    const emitted: string[] = [];
    vi.spyOn(HookSet.prototype, '$leyyo', 'get').mockImplementation(function (
      this: HookSet<object>,
    ) {
      const view = real?.get?.call(this) as HookSet<object>['$leyyo'];
      return {
        ...view,
        emit: (...args: Parameters<typeof view.emit>) => {
          emitted.push(args[0]);
          view.emit(...args);
        },
      };
    });
    const db = PubsubMemory.create().configure({}).attach();
    await db.connect();
    await db.close();
    await flush();
    expect(emitted).toEqual([]);
  });

  it('[10.1.4] a failing hook or transport fails neither connect nor close', async () => {
    pubsubs.hook({
      opened: () => {
        throw new Error('hook down');
      },
      closed: () => Promise.reject(new Error('hook down')),
    });
    pubsubs.hook({
      send: () => Promise.reject(new Error('transport down')),
      request: () => Promise.reject(new Error('not used')),
      consume: () => Promise.resolve(() => Promise.resolve()),
    });
    const db = PubsubMemory.create().configure({}).attach();
    await expect(db.connect()).resolves.toBeUndefined();
    expect(db.isConnected).toBe(true);
    await expect(db.close()).resolves.toBeUndefined();
    await flush();
  });

  it('[10.1.5] $testReset forgets the hooks', async () => {
    const opened: SourceOpened[] = [];
    pubsubs.hook({ opened: (e) => void opened.push(e) });
    pubsubs.$testReset();
    const db = PubsubMemory.create().configure({}).attach();
    await db.connect();
    await flush();
    expect(opened).toHaveLength(0);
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
    await flush();
    expect(opened.find((e) => e.name === 'sharing')?.sharedWith).toEqual({
      area: 'cache',
      name: 'reports',
    });
    expect(opened.find((e) => e.name === 'alone')?.sharedWith).toBeUndefined();
  });

  it('[10.1.7] connect on an open connection tells the hooks once', async () => {
    const opened: SourceOpened[] = [];
    pubsubs.hook({ opened: (e) => void opened.push(e) });
    const db = PubsubMemory.create().configure({}).attach();
    await db.connect();
    await db.connect();
    await db.close();
    await db.close();
    await flush();
    expect(opened).toHaveLength(1);
  });

  it('[10.1.8] a connection with hooks of its own sends only to them, not to the area', async () => {
    const own: string[] = [];
    const area: string[] = [];
    pubsubs.hook(recordingHook(area));
    const db = PubsubMemory.create('reports').configure({}).hook(recordingHook(own)).attach();
    await db.connect();
    await db.close();
    await flush();
    expect(own).toEqual(['opened:reports', 'closed:reports']);
    expect(area).toEqual([]);
  });

  it('[10.1.9] .hook(...) may be called several times; each hook gets the events', async () => {
    const first: string[] = [];
    const sent: { channel: string; data: object }[] = [];
    const db = PubsubMemory.create()
      .configure({})
      .hook(recordingHook(first))
      .hook(recordingTransport(sent))
      .attach();
    await db.connect();
    await flush();
    expect(first).toEqual(['opened:main']);
    expect(sent.map((s) => s.channel)).toEqual(['pubsub.opened']);
  });

  it('[10.1.10] another connection without hooks of its own still goes to the area', async () => {
    const own: string[] = [];
    const area: string[] = [];
    pubsubs.hook(recordingHook(area));
    const mine = PubsubMemory.create('mine').configure({}).hook(recordingHook(own)).attach();
    const plain = PubsubMemory.create('plain').configure({}).attach();
    await mine.connect();
    await plain.connect();
    await flush();
    expect(own).toEqual(['opened:mine']);
    expect(area).toEqual(['opened:plain']);
  });

  it('[10.1.11] an area hook with override takes the events of a connection with its own hooks', async () => {
    const own: string[] = [];
    const area: string[] = [];
    const overriding: string[] = [];
    pubsubs.hook(recordingHook(area));
    pubsubs.hook(recordingHook(overriding), { override: true });
    const db = PubsubMemory.create('reports').configure({}).hook(recordingHook(own)).attach();
    await db.connect();
    await db.close();
    await flush();
    expect(overriding).toEqual(['opened:reports', 'closed:reports']);
    expect(own).toEqual([]);
    expect(area).toEqual([]);
  });

  it('[10.1.12] a hook of every data source reaches a pub/sub connection', async () => {
    const every: string[] = [];
    const sent: { channel: string; data: object }[] = [];
    sourceHooks.hook(recordingHook(every));
    sourceHooks.hook(recordingTransport(sent));
    const db = PubsubMemory.create('reports').configure({}).attach();
    await db.connect();
    await flush();
    expect(every).toEqual(['opened:reports']);
    expect(sent.map((s) => s.channel)).toEqual(['pubsub.opened']);
  });

  it('[10.1.13] .hook(...) after attach is refused', () => {
    const setup = PubsubMemory.create().configure({});
    setup.attach();
    expect(codeOf(() => setup.hook(recordingHook([])))).toBe('leyyo.pubsub.attached');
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
    await flush();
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
    let refused: string | undefined;
    try {
      await db.subscribe({ channels: closed, handler: () => Promise.resolve() });
    } catch (e) {
      refused = e instanceof DeveloperError ? e.code : undefined;
    }
    expect(refused).toBe('leyyo.core.messaging.not-allowed');
    expect(
      codeOf(() => {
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
    await flush();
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

  it('[10.2.3] the stats count what was handled and failed per channel and pattern, and what was published', async () => {
    const stats: object[] = [];
    pubsubs.hook({ endpointStats: (e) => void stats.push(e) });
    const db = PubsubMemory.create('stats').configure({}).attach();
    await db.connect();
    const subscription = await db.subscribe({
      channels: ['orders.order-created', 'payments.*'],
      handler: (m) => {
        const { id } = m.data as { id: number };
        return id === 3 ? Promise.reject(new Error('handler failed')) : Promise.resolve();
      },
    });
    for (const id of [1, 2, 3]) {
      await db.publish('orders.order-created', { data: { id } });
    }
    await db.publish('payments.payment-taken', { data: { id: 4 } });
    await db.drain();
    await messagingHookTool.$testStats();
    await flush();
    expect(stats).toHaveLength(4);
    expect(stats).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          role: 'reader',
          target: 'orders.order-created',
          kind: 'stats',
          stats: expect.objectContaining({ done: 2, failed: 1, deadLettered: 0 }) as unknown,
        }),
        expect.objectContaining({
          role: 'reader',
          target: 'payments.*',
          stats: expect.objectContaining({ done: 1, failed: 0 }) as unknown,
        }),
        expect.objectContaining({
          role: 'writer',
          target: 'orders.order-created',
          stats: expect.objectContaining({ done: 3, failed: 0 }) as unknown,
        }),
        expect.objectContaining({
          role: 'writer',
          target: 'payments.payment-taken',
          stats: expect.objectContaining({ done: 1, failed: 0 }) as unknown,
        }),
      ]),
    );
    for (const e of stats) {
      expect(e).not.toHaveProperty('stats.lag');
    }
    await subscription.stop();
    await db.close();
    messagingHookTool.$testReset();
  });
});
