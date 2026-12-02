import { Fqn, Isolated } from '@leyyo/core';
import { pubsubs } from '@leyyo/pubsub';

/** A class the tests run in an isolated worker: it uses connections it never attached. */
@Isolated()
@Fqn('pubsub-test.ChatReport')
export class ChatReport {
  /** Publishes on `chat` by hand; answers how many connections the worker attached. */
  async publish(text: string): Promise<number> {
    await pubsubs.get('chat').publish('chat.message-sent', { data: { text } });
    return pubsubs.list().length;
  }

  /** Pings the connection of the name; answers how many connections the worker attached. */
  async ping(name: string): Promise<number> {
    await pubsubs.get(name).ping();
    return pubsubs.list().length;
  }

  /** Tries to subscribe on `chat`, which a worker refuses. */
  async subscribe(): Promise<void> {
    await pubsubs.get('chat').subscribe({
      channels: 'chat.message-sent',
      handler: () => Promise.resolve(),
    });
  }
}
