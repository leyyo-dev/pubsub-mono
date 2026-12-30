import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  HookSet,
  hub,
  logger,
  messagingHookTool,
  sourceHooks,
  type MessagingEndpoint,
  type MessagingHook,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { MemoryHub } from '@leyyo/common-testing';
import { pubsubs, type PubsubBase } from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';

const EARLY = 'leyyo.core.hub.endpoints.early';

/** A connected memory pub/sub connection, attached to the pool. */
async function openMemory(name: string): Promise<PubsubMemory> {
  const db = PubsubMemory.create(name).configure({}).attach();
  await db.connect();
  return db;
}

/** Counts how often the endpoints of a connection are read again. */
function countReads(db: PubsubBase): { count: number } {
  const reads = { count: 0 };
  const view = db.$leyyo as { endpoints: PubsubBase['$leyyo']['endpoints'] };
  const read = view.endpoints;
  view.endpoints = () => {
    reads.count += 1;
    return read();
  };
  return reads;
}

/** What a hook was told as declared: `role target`, sorted. */
function told(events: readonly MessagingEndpoint[]): string[] {
  return events.map((e) => `${e.role} ${e.target}`).sort();
}

afterEach(async () => {
  await hub.stop();
  hub.$testReset();
  pubsubs.$testReset();
  sourceHooks.$testReset();
  messagingHookTool.$testReset();
  logger.$testReset();
});

describe('endpoints read again for a late hook (leyyo/common-mono docs/hooks.md, section 7.1)', () => {
  test('[pubsub-t270] a hook attached after the subscribers started and the publishers were declared learns them from the connections, with no warning of lost endpoints', async () => {
    const lines = logger.$testCapture();
    const db = await openMemory('late');
    const subscription = await db.subscribe({
      channels: ['orders.order-created', 'payments.*'],
      reason: 'clears the local cache',
      handler: () => Promise.resolve(),
    });
    db.declare('orders.order-shipped');
    const reads = countReads(db);
    const declared: MessagingEndpoint[] = [];
    pubsubs.hook({ endpointDeclared: (e) => void declared.push(e) });
    await testTool.flush();
    assert.equal(reads.count, 1);
    testMatch.same(told(declared), [
      'reader orders.order-created',
      'reader payments.*',
      'writer orders.order-shipped',
    ]);
    testMatch.like(
      declared.find((e) => e.target === 'payments.*'),
      {
        area: 'pubsub',
        tech: 'memory',
        source: 'late',
        mode: 'broadcast',
        isPattern: true,
        reason: 'clears the local cache',
        kind: 'declared',
      },
    );
    testMatch.same(
      lines.filter((l) => l.error?.code === EARLY),
      [],
    );
    // Read once: a second hook takes what is declared from then on.
    pubsubs.hook({});
    await testTool.flush();
    assert.equal(reads.count, 1);
    await subscription.stop();
    await db.close();
  });

  test('[pubsub-t271] with no hook of the area nothing is read again and nothing is told, whatever else is attached', async () => {
    const lines = logger.$testCapture();
    const db = await openMemory('silent');
    const subscription = await db.subscribe({
      channels: 'orders.order-created',
      handler: () => Promise.resolve(),
    });
    db.declare('orders.order-paid');
    await db.publish('orders.order-created', { data: { id: 1 } });
    await db.drain();
    const reads = countReads(db);
    // A hook of another area raises the attach signal; the pub/sub area still has none.
    new HookSet<MessagingHook>('broker', '@leyyo/pubsub-test').add({});
    await testTool.flush();
    assert.equal(reads.count, 0);
    testMatch.same(
      lines.filter((l) => l.error?.code === EARLY),
      [],
    );
    await subscription.stop();
    await db.close();
  });

  test('[pubsub-t272] only what lives is read again: not a subscriber that stopped, a publisher that only published, or a closed connection', async () => {
    const lines = logger.$testCapture();
    const db = await openMemory('living');
    const closed = await openMemory('closed');
    const stopped = await db.subscribe({
      channels: 'orders.order-created',
      handler: () => Promise.resolve(),
    });
    const subscription = await db.subscribe({
      channels: 'orders.order-paid',
      handler: () => Promise.resolve(),
    });
    await stopped.stop();
    // Published, never declared: it is told as observed with its next message, not as declared.
    await db.publish('orders.order-cancelled', { data: { id: 1 } });
    await db.drain();
    db.declare('orders.order-shipped');
    closed.declare('orders.order-refunded');
    await closed.close();
    const declared: MessagingEndpoint[] = [];
    sourceHooks.hook({ endpointDeclared: (e: MessagingEndpoint) => void declared.push(e) });
    await testTool.flush();
    testMatch.same(told(declared), ['reader orders.order-paid', 'writer orders.order-shipped']);
    testMatch.same(
      lines.filter((l) => l.error?.code === EARLY),
      [],
    );
    await subscription.stop();
    await db.close();
  });

  test('[pubsub-t273] a closed connection gives nothing to a late hook; opened again, the writers it declared before the close are read again when the transport of the hub comes', async () => {
    const lines = logger.$testCapture();
    const db = await openMemory('reopened');
    db.declare('orders.order-shipped');
    await db.close();
    testMatch.same(db.$leyyo.endpoints(), []);
    const declared: MessagingEndpoint[] = [];
    sourceHooks.hook({ endpointDeclared: (e: MessagingEndpoint) => void declared.push(e) });
    await testTool.flush();
    testMatch.same(declared, []);
    // No hook again, as in a process whose hub gets its transport late.
    sourceHooks.$testReset();
    messagingHookTool.$testReset();
    await db.connect();
    const subscription = await db.subscribe({
      channels: 'orders.order-paid',
      handler: () => Promise.resolve(),
    });
    const central = MemoryHub.create();
    hub.use(central.transport());
    await testTool.flush();
    testMatch.same(
      central.sent
        .filter((s) => s.channel === 'pubsub.endpoint-declared')
        .map((s) => {
          const data = s.data as MessagingEndpoint;
          return `${data.role} ${data.target}`;
        })
        .sort(),
      ['reader orders.order-paid', 'writer orders.order-shipped'],
    );
    testMatch.same(
      lines.filter((l) => l.error?.code === EARLY),
      [],
    );
    await subscription.stop();
    await db.close();
  });

  test('[pubsub-t276] a declared channel stays known to a hook attached later after the connection wrote to more other channels than `maxChannels`', async () => {
    const item = PubsubMemory.create('bounded').configure({ maxChannels: 2 }).attach();
    await item.connect();
    item.declare('orders.order-shipped');
    for (const name of ['orders.order-paid', 'orders.order-packed', 'orders.order-sent']) {
      await item.publish(name, { data: {} });
    }
    const declared: MessagingEndpoint[] = [];
    sourceHooks.hook({ endpointDeclared: (e: MessagingEndpoint) => void declared.push(e) });
    await testTool.settle();
    testMatch.same(told(declared), ['writer orders.order-shipped']);
    await item.close();
  });
});
