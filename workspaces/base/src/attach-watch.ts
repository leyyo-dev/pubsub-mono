import { testResets } from '@leyyo/core';
import type { PubsubBase } from './base.ts';

/**
 * Tells the host of the connections attached after it opened the others (inside a bootstrap hook
 * that runs after it, or while the application runs), so they join the lifecycle too (record-39).
 * Internal to `@leyyo/pubsub`.
 */
export interface PubsubAttachWatch {
  /** Sets who is told of every connection attached from now on; the host, once it took its list. */
  watch(listener: (pubsub: PubsubBase) => void): void;
  /** Ends the watch; the host at shutdown. */
  unwatch(): void;
  /** Tells the listener of an attached connection; the pool calls it. Nothing without a listener. */
  added(pubsub: PubsubBase): void;
}

class PubsubAttachWatchImpl implements PubsubAttachWatch {
  private _listener: ((pubsub: PubsubBase) => void) | undefined;

  watch(listener: (pubsub: PubsubBase) => void): void {
    this._listener = listener;
  }

  unwatch(): void {
    this._listener = undefined;
  }

  added(pubsub: PubsubBase): void {
    this._listener?.(pubsub);
  }
}

/** The watch of the connections attached after `PubsubHost` started. */
export const pubsubAttachWatch: PubsubAttachWatch = new PubsubAttachWatchImpl();

// Back to the start in a test: a host of an earlier test never opens what a later one attaches.
testResets.register('leyyo.pubsub.attach-watch', () => {
  pubsubAttachWatch.unwatch();
});
