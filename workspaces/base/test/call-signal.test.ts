import { afterEach, describe, onTestFinished, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  callSignal,
  HandlerTimeoutError,
  logger,
  Output,
  RawInput,
  type HandlerContext,
} from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import {
  CHANNEL_MESSAGE,
  OnChannel,
  PubsubHost,
  pubsubs,
  Subscriber,
  subscribers,
} from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';

const CHANNEL = 'orders.order-paid';

/** What one run of a handler saw: the signal an outgoing call takes, and the message's own. */
interface Seen {
  readonly call: AbortSignal;
  readonly own: AbortSignal | undefined;
}

const seen: Seen[] = [];
let gate = Promise.withResolvers<undefined>();

/** A handler that ignores its signal until `gate` opens, as a payment in flight. */
function pay(own: AbortSignal | undefined): Promise<void> {
  const call = callSignal.signal;
  assert.ok(call !== undefined);
  seen.push({ call, own });
  return gate.promise;
}

@Subscriber()
class PaymentSubscriber {
  @OnChannel(CHANNEL)
  @RawInput()
  @Output('undefined')
  paid(_data: unknown, ctx: HandlerContext): Promise<void> {
    assert.equal(callSignal.signal, ctx.signal);
    return pay(ctx.get(CHANNEL_MESSAGE).signal);
  }
}

afterEach(() => {
  gate.resolve(undefined);
  subscribers.$testReset();
  pubsubs.$testReset();
  logger.$testReset();
  seen.length = 0;
});

/** A connection that hands the messages of `CHANNEL` to `pay`: a plain handler, or a subscriber. */
async function start(isSubscriber: boolean, handlerTimeoutMs: number): Promise<PubsubMemory> {
  gate = Promise.withResolvers<undefined>();
  const connection = PubsubMemory.create()
    .configure({ handlerTimeoutMs, handlerGraceMs: 0, stopTimeoutMs: 20 })
    .attach();
  await connection.connect();
  onTestFinished(async () => {
    gate.resolve(undefined);
    await connection.close();
  });
  if (isSubscriber) {
    const lifecycle = testTool.lifecycle([PubsubHost, PaymentSubscriber]);
    onTestFinished(async () => {
      gate.resolve(undefined);
      await lifecycle.stop();
    });
    await lifecycle.start();
  } else {
    await connection.subscribe({ channels: CHANNEL, handler: (m) => pay(m.signal) });
  }
  return connection;
}

/** The run of the handler number `count`, once it began. */
async function begun(count = 1): Promise<Seen> {
  await testTool.until(() => seen.length === count);
  const run = seen[count - 1];
  assert.ok(run !== undefined);
  return run;
}

describe.each([
  ['a plain handler', false],
  ['a subscriber', true],
] as const)('the signal of the calls of %s', (_name, isSubscriber) => {
  test('[pubsub-t293] is aborted when the time of the message is up, with the reason of its own signal', async () => {
    const connection = await start(isSubscriber, 30);
    await connection.publish(CHANNEL, { data: 1 });
    const { call, own } = await begun();
    assert.equal(call.aborted, false);
    await testTool.until(() => call.aborted);
    assert.ok(call.reason instanceof HandlerTimeoutError);
    if (own !== undefined) {
      assert.equal(own.reason, call.reason);
    }
  });

  test('[pubsub-t294] is left alone by a stop, also when the close no longer waits for the handler', async () => {
    const connection = await start(isSubscriber, 60_000);
    await connection.publish(CHANNEL, { data: 1 });
    const { call, own } = await begun();
    await connection.close();
    assert.equal(connection.isConnected, false);
    if (own !== undefined) {
      assert.equal(own.aborted, true);
    }
    assert.equal(call.aborted, false);
  });

  test('[pubsub-t295] is let go when the handler ends: its time no longer cuts, and the next message has its own', async () => {
    const connection = await start(isSubscriber, 60);
    await connection.publish(CHANNEL, { data: 1 });
    const first = await begun();
    gate.resolve(undefined);
    await connection.drain();
    gate = Promise.withResolvers<undefined>();
    await connection.publish(CHANNEL, { data: 2 });
    const second = await begun(2);
    assert.notEqual(second.call, first.call);
    await testTool.until(() => second.call.aborted);
    assert.equal(first.call.aborted, false);
  });
});
