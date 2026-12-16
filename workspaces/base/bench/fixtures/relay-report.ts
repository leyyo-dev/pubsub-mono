import { Fqn, Isolated } from '@leyyo/core';
import { pubsubs } from '@leyyo/pubsub';

/** A class the bench runs in an isolated worker: its publishes go to the main thread's connection. */
@Isolated()
@Fqn('pubsub-bench.RelayReport')
export class RelayReport {
  /** Does nothing: the cost of the worker alone, taken off the publishes. */
  idle(): Promise<void> {
    return Promise.resolve();
  }

  /** Publishes `count` messages, each awaited before the next. */
  async publishOneByOne(count: number): Promise<void> {
    const connection = pubsubs.get();
    for (let index = 0; index < count; index++) {
      await connection.publish('rentals.bike-rented', { data: { index } });
    }
  }

  /** Starts `count` publishes at once and awaits them all. */
  async publishAtOnce(count: number): Promise<void> {
    const connection = pubsubs.get();
    await Promise.all(
      Array.from({ length: count }, (_, index) =>
        connection.publish('rentals.bike-rented', { data: { index } }),
      ),
    );
  }
}
