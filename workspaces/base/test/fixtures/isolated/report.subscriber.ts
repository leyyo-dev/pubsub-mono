import {
  asl,
  callDeadline,
  Fqn,
  type HandlerContext,
  Input,
  Isolated,
  isolated,
  Lazy,
  logger,
  NotFoundError,
  Output,
} from '@leyyo/core';
import { CHANNEL_MESSAGE, OnChannel, Subscriber } from '@leyyo/pubsub';

const log = logger.named('pubsub-test.IsolatedReportSubscriber');

/** A subscriber whose every message runs in a worker thread of its own. */
@Fqn('pubsub-test.IsolatedReportSubscriber')
@Lazy()
@Isolated()
@Subscriber()
export class IsolatedReportSubscriber {
  /** Logs what the worker thread saw of the message, or fails or waits as its data says. */
  @OnChannel('reports.isolated-built')
  @Input('string')
  @Output('undefined')
  async built(data: string, ctx: HandlerContext): Promise<void> {
    const message = ctx.get(CHANNEL_MESSAGE);
    if (data === 'missing') {
      throw new NotFoundError({ entity: 'report', id: data });
    }
    if (data === 'wait') {
      const signal = isolated.signal;
      log.info('message waiting');
      await new Promise<void>((resolve) => {
        if (signal?.aborted === true) {
          resolve();
          return;
        }
        signal?.addEventListener('abort', () => {
          resolve();
        });
      });
      log.info('message aborted');
      return;
    }
    log.info('message handled', {
      data,
      isWorker: isolated.isWorker,
      channel: message.channel,
      header: message.headers['correlation-id'] ?? '',
      correlationId: asl.correlationId ?? '',
      leftMs: callDeadline.remainingMs ?? -1,
    });
  }
}
