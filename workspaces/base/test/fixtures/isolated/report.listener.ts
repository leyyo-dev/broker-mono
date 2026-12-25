import {
  asl,
  callSignal,
  type HandlerContext,
  Fqn,
  Input,
  Isolated,
  isolated,
  Lazy,
  logger,
  NotFoundError,
  Output,
} from '@leyyo/core';
import { EVENT_MESSAGE, Listener, OnEvent } from '@leyyo/broker';

const log = logger.named('broker-test.IsolatedReportListener');

/** A listener whose every message runs in a worker thread of its own. */
@Fqn('broker-test.IsolatedReportListener')
@Lazy()
@Isolated()
@Listener()
export class IsolatedReportListener {
  /** Logs what the worker thread saw of the message, or fails or waits as its data says. */
  @OnEvent('reports.isolated-requested')
  @Input('string')
  @Output('undefined')
  async requested(data: string, ctx: HandlerContext): Promise<void> {
    const message = ctx.get(EVENT_MESSAGE);
    if (data === 'missing') {
      throw new NotFoundError({ entity: 'report', id: data });
    }
    if (data === 'wait' || data === 'finish') {
      const signal = isolated.signal;
      log.info('message waits');
      await new Promise<void>((resolve) => {
        signal?.addEventListener('abort', () => {
          log.info('message aborted');
          resolve();
        });
      });
      if (data === 'finish') {
        // The rest of the work, after the stop: its calls are not cut.
        await new Promise((resolve) => setTimeout(resolve, 100));
        log.info('message finished', { isCut: callSignal.signal?.aborted ?? 'none' });
      }
      return;
    }
    log.info('message handled', {
      data,
      isWorker: isolated.isWorker,
      key: message.key ?? '',
      header: message.headers['correlation-id'] ?? '',
      correlationId: asl.correlationId ?? '',
    });
  }
}
