import { asl, Fqn, Isolated } from '@leyyo/core';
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

  /** Publishes with a header only the connection writes; the main thread refuses it. */
  async publishReserved(): Promise<void> {
    await new StockPublisher().changed({ sku: 's-0' }, { headers: { 'data-version': '9' } });
  }
}
