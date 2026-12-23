import { logger } from '@leyyo/core';

const log = logger.named('leyyo.pubsub.ChannelCache');

/**
 * What a connection keeps per channel, with a bound (`prd.6.1`): at most `max()` entries, the
 * least recently used evicted first, with a warning the first time and a debug line after. Channels
 * per tenant or per device would otherwise grow it for the life of the pod. An evicted entry is
 * made again on its next use.
 */
export class ChannelCache<V> {
  private readonly _items = new Map<string, V>();
  private _isFullTold = false;

  /**
   * @param _context the connection and what is cached, for the logs.
   * @param _context.pubsub the name of the connection.
   * @param _context.cache what is cached (`writer markers`).
   * @param _max the most entries, read when one is added (the options are read after the load).
   */
  constructor(
    private readonly _context: { readonly pubsub: string; readonly cache: string },
    private readonly _max: () => number,
  ) {}

  /** The number of entries. */
  get size(): number {
    return this._items.size;
  }

  /** The entry of a channel, marked as used; `undefined` when there is none. */
  get(channel: string): V | undefined {
    const value = this._items.get(channel);
    if (value !== undefined) {
      // Set again at the end, so the first key is always the least recently used.
      this._items.delete(channel);
      this._items.set(channel, value);
    }
    return value;
  }

  /** Keeps the entry of a channel; when the cache is full, the least recently used goes first. */
  set(channel: string, value: V): void {
    this._items.delete(channel);
    const max = this._max();
    while (this._items.size >= max) {
      const oldest = this._items.keys().next().value;
      if (oldest === undefined) {
        break;
      }
      this._items.delete(oldest);
      this._evicted(max);
    }
    this._items.set(channel, value);
  }

  /** Every channel with its entry, least recently used first; marks none as used. */
  entries(): [channel: string, value: V][] {
    return [...this._items];
  }

  /** Logs an eviction: a warning the first time, a debug line after. */
  private _evicted(max: number): void {
    if (this._isFullTold) {
      log.debug('a channel left a full cache', { ...this._context, max });
      return;
    }
    this._isFullTold = true;
    log.warn('a cache of channels is full; the least recently used ones are evicted', {
      ...this._context,
      max,
      hint: 'An evicted channel is made again on its next use; raise maxChannels when many channels are used all the time.',
    });
  }
}
