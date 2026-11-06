import {
  PubSub,
  PubSubSetup,
  type PubSubSetupOptions,
  type WireListener,
  type WireListenOptions,
  type WireMessage,
} from '@leyyo/pubsub';

/** What `MemoryPubSub` keeps: the messages published to each channel, with the prefix. */
export type MemoryChannels = Map<string, WireMessage[]>;

/** Whether a channel matches a pattern where `*` stands for one segment. */
function matches(pattern: string, channel: string): boolean {
  const want = pattern.split('.');
  const got = channel.split('.');
  return want.length === got.length && want.every((w, i) => w === '*' || w === got[i]);
}

/**
 * A pub/sub in the process's memory, for tests of code that publishes or subscribes:
 * `MemoryPubSub.create().attach()`. A message reaches the listeners of the moment, as on a server;
 * `native` keeps every published message for assertions.
 */
export class MemoryPubSub extends PubSub<MemoryChannels> {
  private readonly _channels: MemoryChannels = new Map();
  private readonly _listeners = new Set<WireListenOptions>();
  private _isConnected = false;

  /** The setup of a memory pub/sub. */
  static create(name?: string): PubSubSetup<MemoryPubSub> {
    return new PubSubSetup<MemoryPubSub>(name, (o, n) => new MemoryPubSub(n, o));
  }

  protected constructor(name: string | undefined, options: Readonly<PubSubSetupOptions> = {}) {
    super('memory', name, options.pubsub);
  }

  /** The messages published to each channel. */
  get native(): MemoryChannels {
    return this._channels;
  }

  /** Whether the connection is open. */
  get isConnected(): boolean {
    return this._isConnected;
  }

  /** Opens the connection. */
  connect(): Promise<void> {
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
      stop: () => {
        this._listeners.delete(options);
        return Promise.resolve();
      },
    });
  }
}
