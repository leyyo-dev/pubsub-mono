import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { AsyncLocalStorage } from 'node:async_hooks';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { logger, tracing, type CallTracer, type HeaderBag } from '@leyyo/core';
import { OnChannel, pubsubs, Subscriber, subscribers } from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';

/** A span of the fake tracer. */
interface FakeSpan {
  readonly name: string;
  readonly kind: string;
  readonly traceId: string;
  readonly spanId: string;
  readonly parentId: string | undefined;
}

/**
 * A tracer like `@leyyo/app-otel`'s: the active span is the parent, else the trace read from the
 * headers; `traceparent` written and read as W3C Trace Context.
 */
class FakeTracer implements CallTracer {
  readonly spans: FakeSpan[] = [];
  private readonly _active = new AsyncLocalStorage<FakeSpan>();
  private _next = 0;

  start(name: string, kind: string, parent: unknown): ReturnType<CallTracer['start']> {
    const base = this._active.getStore() ?? (parent as FakeSpan | undefined);
    const span: FakeSpan = {
      name,
      kind,
      traceId: base?.traceId ?? this._id(32),
      spanId: this._id(16),
      parentId: base?.spanId,
    };
    this.spans.push(span);
    return {
      within: (fn) => this._active.run(span, fn),
      end: () => undefined,
    };
  }

  inject(headers: Record<string, string>): void {
    const span = this._active.getStore();
    if (span !== undefined) {
      headers['traceparent'] = `00-${span.traceId}-${span.spanId}-01`;
    }
  }

  extract(headers: HeaderBag): unknown {
    const value = headers['traceparent'];
    const [, traceId, spanId] = (typeof value === 'string' ? value : '').split('-');
    return traceId === undefined || spanId === undefined
      ? undefined
      : { name: 'remote', kind: 'remote', traceId, spanId, parentId: undefined };
  }

  activeIds(): { traceId: string; spanId: string } | undefined {
    const span = this._active.getStore();
    return span === undefined ? undefined : { traceId: span.traceId, spanId: span.spanId };
  }

  private _id(length: number): string {
    this._next++;
    return this._next.toString(16).padStart(length, '0');
  }
}

const TRACE_ID = '4bf92f3577b34da6a3ce929d0e0e4736';
const PARENT_ID = '00f067aa0ba902b7';

@Subscriber()
class StockLevelSubscriber {
  @OnChannel('stocks.level-changed')
  changed(): Promise<void> {
    return Promise.reject(new Error('warehouse down'));
  }
}

afterEach(async () => {
  await subscribers.stop();
  subscribers.$testReset();
  pubsubs.$testReset();
  logger.$testReset();
  tracing.$testReset();
});

describe('trace of a message', () => {
  test('[pubsub-t179] the subscriber continues the trace of the message; the lines after the handler carry it', async () => {
    const tracer = new FakeTracer();
    tracing.use(tracer);
    const printed: string[] = [];
    const spies = (['log', 'warn', 'error'] as const).map((k) =>
      vi.spyOn(console, k).mockImplementation((text: unknown) => {
        printed.push(String(text));
      }),
    );
    onTestFinished(() => {
      for (const spy of spies) {
        spy.mockRestore();
      }
    });
    const pubsub = PubsubMemory.create().configure({}).attach();
    await pubsub.connect();
    await subscribers.mount({ subscribers: [StockLevelSubscriber] });
    await pubsub.publish('stocks.level-changed', {
      data: {},
      headers: { traceparent: `00-${TRACE_ID}-${PARENT_ID}-01` },
    });
    await testTool.until(
      () => printed.some((p) => p.includes('a pub/sub message could not be handled')),
      { timeoutMs: 5_000, intervalMs: 10 },
    );
    await testTool.flush();
    const message = tracer.spans.find((s) => s.name === 'process stocks.level-changed');
    testMatch.like(message, { kind: 'event', traceId: TRACE_ID, parentId: PARENT_ID });
    testMatch.like(
      tracer.spans.find((s) => s.name.includes('StockLevelSubscriber')),
      { traceId: TRACE_ID, parentId: message?.spanId },
    );
    // The handler's failure is written after its span ended, the connection's after it.
    for (const text of ['handler failed', 'a pub/sub message could not be handled']) {
      const line = printed.find((p) => p.includes(text));
      assert.ok(line !== undefined, text);
      testMatch.like(JSON.parse(line), { context: { kind: 'event', traceId: TRACE_ID } });
    }
  });
});
