import { logger } from '@leyyo/core';
import type { PubsubMessage, Subscription } from './base.ts';
import { pubsubMetrics } from './metrics.ts';
import { FQN } from './leyyo/namespace.ts';

/** How a subscription read through `pubsub.iterate(...)` is made. */
export interface IterateOptions {
  /**
   * Ends the iteration when aborted: the loop ends without an error, the subscription stops and the
   * messages still held are dropped.
   */
  readonly signal?: AbortSignal;
  /** Why the subscriber is there, in a few words; it goes to the central application with it. */
  readonly reason?: string;
  /**
   * How many received messages the iterator holds while the loop works on an earlier one (1 to
   * 100000); the connection's `maxPending` (1000) by default. One more is dropped, counted as
   * `dropped` and warned about once per overflow: a loop that falls behind loses the newest
   * messages, never memory.
   */
  readonly maxHeld?: number;
}

/**
 * The messages of a subscription as an async iterator: `for await (const m of events)`. It ends
 * when the signal of `iterate` aborts, when the loop leaves (`break`, `return`, a throw), on
 * `stop()` or `await using`, and when the connection closes; the subscription stops then.
 */
export interface PubsubIterator<D = unknown>
  extends AsyncIterableIterator<PubsubMessage<D>, undefined, undefined>, AsyncDisposable {
  /** The channels and patterns, by their names. */
  readonly channels: readonly string[];
  /** Ends the iteration and stops the subscription; the messages still held are dropped. */
  stop(): Promise<void>;
}

/** What the handler of an iterator's subscription tells the base about a message. */
export type IteratorOutcome = 'held' | 'dropped';

/** A message held for the loop, with the channel or pattern its metrics are counted by. */
interface Held<D> {
  readonly message: PubsubMessage<D>;
  readonly subscribed: string;
}

const log = logger.named(FQN.of('PubsubIterator'));

/**
 * The iterator `PubsubBase.iterate` builds: the handler of its subscription holds the messages,
 * the loop takes them. Only the base creates it.
 * @internal
 */
export class PubsubIteratorImpl<D> implements PubsubIterator<D> {
  private readonly _held: Held<D>[] = [];
  private _waiters: (() => void)[] = [];
  private _isEnded = false;
  private _isOverflowing = false;
  private _subscription: Subscription | undefined;
  /** The `signal` of every message handed out; aborted when the iteration ends. */
  private readonly _ended = new AbortController();
  private readonly _onAbort = (): void => {
    void this.stop();
  };

  constructor(
    private readonly _pubsub: string,
    private readonly _driver: string,
    private readonly _maxHeld: number,
    private readonly _signal: AbortSignal | undefined,
  ) {
    _signal?.addEventListener('abort', this._onAbort, { once: true });
  }

  get channels(): readonly string[] {
    return this._subscription?.channels ?? [];
  }

  /** Takes the subscription once it runs; stops it when the iteration ended meanwhile. */
  async attach(subscription: Subscription): Promise<void> {
    this._subscription = subscription;
    if (this._isEnded || this._signal?.aborted === true) {
      await this.stop();
    }
  }

  /** Holds a message of the subscription; `dropped` when the iterator holds `maxHeld` or ended. */
  push(message: PubsubMessage<D>, subscribed: string): IteratorOutcome {
    if (this._isEnded) {
      return 'dropped';
    }
    if (this._held.length >= this._maxHeld) {
      if (!this._isOverflowing) {
        this._isOverflowing = true;
        log.warn('an iterator holds too many messages; new ones are dropped', {
          pubsub: this._pubsub,
          driver: this._driver,
          channel: subscribed,
          maxHeld: this._maxHeld,
        });
      }
      return 'dropped';
    }
    this._held.push({ message: { ...message, signal: this._ended.signal }, subscribed });
    this._wake();
    return 'held';
  }

  /** Ends the iteration: the connection closed or the subscription stopped. */
  end(): void {
    if (this._isEnded) {
      return;
    }
    this._isEnded = true;
    this._signal?.removeEventListener('abort', this._onAbort);
    for (const held of this._held.splice(0)) {
      pubsubMetrics.received(this._pubsub, held.subscribed, 'dropped');
    }
    this._ended.abort();
    this._wake();
  }

  /**
   *
   */
  async next(): Promise<IteratorResult<PubsubMessage<D>, undefined>> {
    for (;;) {
      const held = this._held.shift();
      if (held !== undefined) {
        if (this._held.length < this._maxHeld / 2) {
          this._isOverflowing = false;
        }
        pubsubMetrics.received(this._pubsub, held.subscribed, 'ok');
        return { value: held.message, done: false };
      }
      if (this._isEnded) {
        return { value: undefined, done: true };
      }
      await new Promise<void>((resolve) => {
        this._waiters.push(resolve);
      });
    }
  }

  /**
   *
   */
  async return(): Promise<IteratorResult<PubsubMessage<D>, undefined>> {
    await this.stop();
    return { value: undefined, done: true };
  }

  async stop(): Promise<void> {
    this.end();
    const subscription = this._subscription;
    this._subscription = undefined;
    await subscription?.stop();
  }

  /**
   *
   */
  [Symbol.asyncIterator](): this {
    return this;
  }

  /**
   *
   */
  [Symbol.asyncDispose](): Promise<void> {
    return this.stop();
  }

  private _wake(): void {
    const waiters = this._waiters;
    this._waiters = [];
    waiters.forEach((w) => {
      w();
    });
  }
}
