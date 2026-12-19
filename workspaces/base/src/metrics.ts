import { metricFactory, testResets, type MetricCounter, type MetricHistogram } from '@leyyo/core';

/**
 * How a received message ended: handled, failed in its handler, not JSON, or dropped unhandled
 * (its subscriber held `maxPending` messages already, stopped before it came to it, or came to it
 * after its deadline).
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
  /**
   * Counts a message a subscriber came to after its deadline (`deadline` of `publish`): it is not
   * handled and dropped, so it is counted as `dropped` in the received messages too. Labelled as
   * `received`, by the channel or pattern it was subscribed with.
   */
  expired(connection: string, channel: string): void;
  /** Only for tests: forgets the metrics, so they are created again at their next use. */
  $testReset(): void;
}

class PubsubMetricsImpl implements PubsubMetrics {
  private _published: MetricCounter | undefined;
  private _received: MetricCounter | undefined;
  private _duration: MetricHistogram | undefined;
  private _expired: MetricCounter | undefined;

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

  expired(connection: string, channel: string): void {
    this._expired ??= metricFactory.createCounter({
      name: 'pubsub_messages_expired_total',
      help: 'Messages a subscriber came to after their deadline, which are not handled and dropped',
      labelNames: ['connection', 'channel'],
    });
    this._expired.inc({ connection, channel });
  }

  $testReset(): void {
    this._expired = undefined;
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
