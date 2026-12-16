import { DeveloperError, type HookSet } from '@leyyo/core';
import {
  PubsubBase,
  PubsubSetup,
  type PubsubOptions,
  type PubsubHook,
  type PubsubSettings,
  type WireListener,
  type WireListenOptions,
  type WireMessage,
} from '@leyyo/pubsub';

/** The options of a memory pub/sub: only the channel prefix. */
export type PubsubMemoryOptions = PubsubOptions;

/** What `PubsubMemory` keeps: the messages published to each channel, with the prefix. */
export type MemoryChannels = Map<string, WireMessage[]>;

/** Whether a channel matches a pattern where `*` stands for one segment. */
function matches(pattern: string, channel: string): boolean {
  const want = pattern.split('.');
  const got = channel.split('.');
  return want.length === got.length && want.every((w, i) => w === '*' || w === got[i]);
}

/**
 * A pub/sub in the process's memory, for tests of code that publishes or subscribes:
 * `PubsubMemory.create().configure({}).attach()`. A message reaches the listeners of the moment, as
 * on a server; `native` keeps every published message for assertions. It has no config:
 * `.configure(...)` takes only options.
 */
export class PubsubMemory extends PubsubBase<MemoryChannels> {
  /** Opens at start unless `eager: false` (or the area's `_EAGER` key) says otherwise. */
  static override defaultEager = true;

  private readonly _channels: MemoryChannels = new Map();
  private readonly _listeners = new Set<WireListenOptions>();
  /** The listeners `$testEnd` ended: they take nothing and tell they no longer run. */
  private readonly _ended = new WeakSet<WireListenOptions>();
  private _isConnected = false;

  /** The setup of a memory pub/sub. */
  static create(name?: string): PubsubSetup<PubsubMemory, PubsubMemoryOptions> {
    return new PubsubSetup<PubsubMemory, PubsubMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new PubsubMemory(n, settings, hooks),
      undefined,
    );
  }

  protected constructor(
    name: string,
    settings: PubsubSettings<PubsubMemoryOptions, PubsubMemoryOptions>,
    hooks?: HookSet<PubsubHook>,
  ) {
    super('memory', name, settings, undefined, hooks);
  }

  /**
   * The messages published to each channel.
   * @throws {DeveloperError} `leyyo.pubsub.not-open` while the connection is not open.
   */
  get native(): MemoryChannels {
    if (!this._isConnected) {
      throw new DeveloperError(
        'leyyo.pubsub.not-open',
        'The memory channels exist once the connection is opened',
        {
          connection: this.name,
          driver: this.tech,
          hint: 'A memory connection opens at bootstrap unless it says eager: false (or PUBSUB_EAGER=false), else on its first publish; it closes at shutdown.',
          fix: 'Await pubsub.connect() before reading .native, read it after a publish, or leave the memory connection eager.',
        },
      );
    }
    return this._channels;
  }

  /** Whether the connection is open. */
  get isConnected(): boolean {
    return this._isConnected;
  }

  /**
   * Only for tests: ends the listeners of a channel or pattern as if their subscriptions were lost
   * and never restored, so they take no more messages and tell they are no longer running
   * (`WireListener.isRunning`).
   */
  $testEnd(channel: string): void {
    for (const listener of [...this._listeners]) {
      if (listener.channels.includes(channel) || listener.patterns.includes(channel)) {
        this._listeners.delete(listener);
        this._ended.add(listener);
      }
    }
  }

  /** Opens the connection. */
  protected open(): Promise<void> {
    this._isConnected = true;
    return Promise.resolve();
  }

  protected disconnect(): Promise<void> {
    this._isConnected = false;
    this._listeners.clear();
    return Promise.resolve();
  }

  protected sendPing(): Promise<void> {
    return Promise.resolve();
  }

  protected send(channel: string, message: WireMessage): Promise<void> {
    const list = this._channels.get(channel) ?? [];
    list.push(message);
    this._channels.set(channel, list);
    const index = list.length - 1;
    for (const listener of this._listeners) {
      const hits =
        listener.channels.filter((c) => c === channel).length +
        listener.patterns.filter((p) => matches(p, channel)).length;
      for (let hit = 0; hit < hits; hit++) {
        listener.onMessage(channel, { ...message, messageId: `${channel}:${String(index)}` });
      }
    }
    return Promise.resolve();
  }

  protected listen(options: WireListenOptions): Promise<WireListener> {
    this._listeners.add(options);
    return Promise.resolve({
      isRunning: () => !this._ended.has(options),
      stop: () => {
        this._listeners.delete(options);
        return Promise.resolve();
      },
    });
  }
}
