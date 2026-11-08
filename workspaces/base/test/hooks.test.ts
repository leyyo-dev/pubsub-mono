import { afterEach, describe, expect, it, vi } from 'vitest';
import { HookSet, type HookTransport, type SourceClosed, type SourceOpened } from '@leyyo/core';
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
    const view = vi.spyOn(HookSet.prototype, '$leyyo', 'get');
    const db = PubsubMemory.create().configure({}).attach();
    await db.connect();
    await db.close();
    await flush();
    expect(view).not.toHaveBeenCalled();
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
});
