import { metricFactory, testResets, type MetricCounter, type MetricHistogram } from '@leyyo/core';

/**
 * How a received message ended: handled, failed in its handler, not JSON, or dropped unhandled
 * (its subscriber held `maxPending` messages already, or stopped before it came to it).
 */
export type ReceiveResult = 'ok' | 'failed' | 'invalid' | 'dropped';

/**
 * The Prometheus metrics of the pub/sub connections, created through `metricFactory` of
 * `@leyyo/core` at their first use. Nothing is measured until the application plugs a metrics
 * package into the core.
 */
export interface PubsubMetrics {
  /** Counts a message published to a channel. */
  published(connection: string, channel: string): void;
  /**
   * Counts a received message by the channel or pattern it was subscribed with (never the channel
   * a pattern matched, so the label values stay bounded); a handled one (`ok`, `failed`) also gives
   * how long its handler took.
   */
  received(connection: string, channel: string, result: ReceiveResult, seconds?: number): void;
  /** Only for tests: forgets the metrics, so they are created again at their next use. */
  $testReset(): void;
}

class PubsubMetricsImpl implements PubsubMetrics {
  private _published: MetricCounter | undefined;
  private _received: MetricCounter | undefined;
  private _duration: MetricHistogram | undefined;

  published(connection: string, channel: string): void {
    this._published ??= metricFactory.createCounter({
      name: 'pubsub_messages_published_total',
      help: 'Messages published to a channel',
      labelNames: ['connection', 'channel'],
    });
    this._published.inc({ connection, channel });
  }

  received(connection: string, channel: string, result: ReceiveResult, seconds?: number): void {
    this._received ??= metricFactory.createCounter({
      name: 'pubsub_messages_received_total',
      help: 'Messages received from a channel, by how their handling ended',
      labelNames: ['connection', 'channel', 'result'],
    });
    this._received.inc({ connection, channel, result });
    if (seconds !== undefined) {
      this._duration ??= metricFactory.createHistogram({
        name: 'pubsub_message_duration_seconds',
        help: 'How long the handler of a received message took',
        labelNames: ['connection', 'channel'],
      });
      this._duration.observe({ connection, channel }, seconds);
    }
  }

  $testReset(): void {
    this._published = undefined;
    this._received = undefined;
    this._duration = undefined;
  }
}

/** The metrics of the pub/sub connections of the process. */
export const pubsubMetrics: PubsubMetrics = new PubsubMetricsImpl();

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.pubsub.metrics', () => {
  pubsubMetrics.$testReset();
});
