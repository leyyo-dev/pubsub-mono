import { testResets } from '@leyyo/core';

/** A counter of `@leyyo/app-infra`, as far as the pub/sub uses it. */
interface MetricCounter {
  inc(labels: Readonly<Record<string, string>>, value?: number): void;
}

/** A histogram of `@leyyo/app-infra`, as far as the pub/sub uses it. */
interface MetricHistogram {
  observe(labels: Readonly<Record<string, string>>, value: number): void;
}

/** The part of `metrics` of `@leyyo/app-infra` the pub/sub needs. */
export interface MetricFactory {
  createCounter(config: {
    name: string;
    help: string;
    labelNames: readonly string[];
  }): MetricCounter;
  createHistogram(config: {
    name: string;
    help: string;
    labelNames: readonly string[];
  }): MetricHistogram;
}

/**
 * How a received message ended: handled, failed in its handler, not JSON, or dropped unhandled
 * (its subscriber held `maxPending` messages already, or stopped before it came to it).
 */
export type ReceiveResult = 'ok' | 'failed' | 'invalid' | 'dropped';

/**
 * The Prometheus metrics of the pub/sub connections. Nothing is measured until the host attaches
 * them, which it does only when the application has imported `@leyyo/app-infra`.
 */
export interface PubsubMetrics {
  /** Creates the metrics once; later calls do nothing. */
  attach(factory: MetricFactory): void;
  /** Counts a message published to a channel. */
  published(connection: string, channel: string): void;
  /**
   * Counts a received message by the channel or pattern it was subscribed with (never the channel
   * a pattern matched, so the label values stay bounded); a handled one (`ok`, `failed`) also gives
   * how long its handler took.
   */
  received(connection: string, channel: string, result: ReceiveResult, seconds?: number): void;
  /** Only for tests: forgets the metrics, so another factory can be attached. */
  $testReset(): void;
}

class PubsubMetricsImpl implements PubsubMetrics {
  private _published: MetricCounter | undefined;
  private _received: MetricCounter | undefined;
  private _duration: MetricHistogram | undefined;

  attach(factory: MetricFactory): void {
    if (this._published !== undefined) {
      return;
    }
    this._published = factory.createCounter({
      name: 'pubsub_messages_published_total',
      help: 'Messages published to a channel',
      labelNames: ['connection', 'channel'],
    });
    this._received = factory.createCounter({
      name: 'pubsub_messages_received_total',
      help: 'Messages received from a channel, by how their handling ended',
      labelNames: ['connection', 'channel', 'result'],
    });
    this._duration = factory.createHistogram({
      name: 'pubsub_message_duration_seconds',
      help: 'How long the handler of a received message took',
      labelNames: ['connection', 'channel'],
    });
  }

  published(connection: string, channel: string): void {
    this._published?.inc({ connection, channel });
  }

  received(connection: string, channel: string, result: ReceiveResult, seconds?: number): void {
    this._received?.inc({ connection, channel, result });
    if (seconds !== undefined) {
      this._duration?.observe({ connection, channel }, seconds);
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
