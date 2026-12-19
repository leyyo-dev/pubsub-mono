import { asl, Fqn, Isolated, tracing } from '@leyyo/core';
import { FakeTracer } from '../fake-tracer.ts';
import { Emit, emitted, Publisher, type EmitOptions } from '@leyyo/pubsub';

/** A publisher the isolated class publishes with. */
@Publisher()
@Fqn('pubsub-test.StockPublisher')
export class StockPublisher {
  @Emit('stock.level-changed')
  changed(data: { sku: string }, options?: EmitOptions): Promise<void> {
    return emitted(data, options);
  }
}

/** A class the tests run in an isolated worker: it publishes, and the main thread sends it. */
@Isolated()
@Fqn('pubsub-test.StockReport')
export class StockReport {
  /** Publishes one message and answers the correlation id of the worker's call. */
  async publish(sku: string): Promise<string> {
    await new StockPublisher().changed({ sku });
    return asl.correlationId ?? '';
  }

  /** Starts `count` publishes at once, without awaiting one before the next. */
  async publishAtOnce(count: number): Promise<void> {
    const publisher = new StockPublisher();
    await Promise.all(
      Array.from({ length: count }, (_, index) => publisher.changed({ sku: `s-${String(index)}` })),
    );
  }

  /** Publishes in a span of a trace of its own, as `@leyyo/app-otel` would in the worker. */
  async publishTraced(traceId: string): Promise<void> {
    const tracer = new FakeTracer(traceId);
    tracing.use(tracer);
    const span = tracer.start('report', 'internal', undefined);
    await span.within(() => new StockPublisher().changed({ sku: 's-t' }));
  }

  /** Publishes with a deadline given as a `Date`, which crosses to the main thread as a time. */
  async publishWithDeadline(at: number): Promise<void> {
    await new StockPublisher().changed({ sku: 's-d' }, { deadline: new Date(at) });
  }

  /** Publishes with a header only the connection writes; the main thread refuses it. */
  async publishReserved(): Promise<void> {
    await new StockPublisher().changed({ sku: 's-0' }, { headers: { 'data-version': '9' } });
  }
}
