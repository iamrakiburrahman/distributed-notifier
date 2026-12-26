import {
  DeliveryState,
  IQueueEngine,
  JobEnqueueOptions,
  JobHandler,
  NotificationJob,
} from '../../types/queue.js';
import { NotificationPayload } from '../../types/notification.js';
import { RedisConnectionConfig } from '../../types/config.js';

// Delivery progress travels inside the BullMQ job data, next to the payload fields
const STATE_KEY = '__deliveryState';
const CUSTOM_BACKOFF = 'distributed-notifier';

function packJobData(payload: NotificationPayload, state: DeliveryState): Record<string, unknown> {
  return { ...payload, [STATE_KEY]: state };
}

function unpackJobData(data: Record<string, unknown>): { payload: NotificationPayload; state: DeliveryState } {
  const { [STATE_KEY]: state, ...payload } = data;
  return {
    payload: payload as unknown as NotificationPayload,
    state: (state as DeliveryState | undefined) ?? { delivered: [] },
  };
}

export class BullMQQueueEngine implements IQueueEngine {
  public readonly mode = 'bullmq' as const;
  private readonly redisConfig: RedisConnectionConfig | string;
  private readonly maxConcurrency: number;
  private closePromise?: Promise<void>;
  private readonly pendingFailures = new Set<Promise<void>>();
  private queueInstance?: unknown;
  private workerInstance?: unknown;
  private onJobFailed?: (job: NotificationJob, error: Error) => Promise<void>;

  constructor(redisConfig: RedisConnectionConfig | string, maxConcurrency = 10) {
    this.redisConfig = redisConfig;
    this.maxConcurrency = Math.max(1, maxConcurrency);
  }

  public setFailureHandler(handler: (job: NotificationJob, error: Error) => Promise<void>): void {
    this.onJobFailed = handler;
  }

  private async getBullMQ(): Promise<{ Queue: unknown; Worker: unknown }> {
    try {
      // Dynamic import to prevent crash when optional peer dependencies are not installed
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      const bullmq = await (Function('return import("bullmq")')() as Promise<any>);
      return { Queue: bullmq.Queue, Worker: bullmq.Worker };
    } catch {
      throw new Error(
        'BullMQ is not installed. To use mode: "redis", please install optional dependencies:\n' +
        '  npm install bullmq ioredis\n' +
        'Or switch to mode: "memory" for zero-dependency execution.'
      );
    }
  }

  public async enqueue(payload: NotificationPayload, options: JobEnqueueOptions = {}): Promise<string> {
    const { Queue } = await this.getBullMQ();

    if (this.closePromise) {
      throw new Error('Queue engine is closed and cannot accept new jobs');
    }

    if (!this.queueInstance) {
      const redisOptions = typeof this.redisConfig === 'string'
        ? { connection: { url: this.redisConfig } }
        : { connection: this.redisConfig };
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      this.queueInstance = new (Queue as any)('notifications-queue', redisOptions);
    }

    const priority = options.priority ?? (payload.priority === 'HIGH' ? 1 : payload.priority === 'LOW' ? 10 : 5);
    const retryPolicy = options.retryPolicy || {
      maxAttempts: 3,
      backoffMs: 1000,
      backoffFactor: 2,
    };

    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    const job = await (this.queueInstance as any).add('notification-job', packJobData(payload, options.state ?? { delivered: [] }), {
      priority,
      delay: options.delayMs,
      attempts: retryPolicy.maxAttempts,
      // BullMQ's built-in exponential backoff always doubles; other factors need our strategy
      backoff:
        retryPolicy.backoffFactor === 2
          ? { type: 'exponential', delay: retryPolicy.backoffMs }
          : { type: CUSTOM_BACKOFF, delay: retryPolicy.backoffMs, factor: retryPolicy.backoffFactor },
    });

    return job.id ? String(job.id) : payload.id;
  }

  private workerPromise?: Promise<void>;

  public process(handler: JobHandler): void {
    this.workerPromise = this.getBullMQ().then(({ Worker }) => {
      const redisOptions = typeof this.redisConfig === 'string'
        ? { connection: { url: this.redisConfig } }
        : { connection: this.redisConfig };

      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      const worker = new (Worker as any)(
        'notifications-queue',
        // eslint-disable-next-line @typescript-eslint/no-explicit-any
        async (job: any) => {
          const { payload, state } = unpackJobData(job.data);
          await handler(payload, {
            id: String(job.id || payload.id),
            attempt: job.attemptsMade + 1,
            maxAttempts: job.opts?.attempts || 1,
            enqueuedAt: job.timestamp || Date.now(),
            state,
            saveState: async (next) => {
              await job.updateData(packJobData(payload, next));
            },
          });
        },
        {
          ...redisOptions,
          concurrency: this.maxConcurrency,
          settings: {
            // eslint-disable-next-line @typescript-eslint/no-explicit-any
            backoffStrategy: (attemptsMade: number, _type: string, _err: Error, job: any) => {
              const { delay = 1000, factor = 2 } = job?.opts?.backoff ?? {};
              return Math.round(delay * Math.pow(factor, attemptsMade - 1));
            },
          },
        }
      );

      worker.on('failed', (job: any, err: Error) => {
        // finishedOn is also set when BullMQ gives up early, e.g. after repeated stalls
        const isFinal = job && (job.finishedOn || job.attemptsMade >= (job.opts?.attempts || 1));
        if (!isFinal || !this.onJobFailed) return;

        const { payload, state } = unpackJobData(job.data);
        const pending = this.onJobFailed(
          {
            id: String(job.id || payload.id),
            payload,
            attemptsMade: job.attemptsMade,
            maxAttempts: job.opts?.attempts || 1,
            enqueuedAt: job.timestamp || Date.now(),
            state,
          },
          err
        )
          .catch((handlerErr) => {
            console.error(`Failure handler threw for job ${job.id}:`, handlerErr);
          })
          .finally(() => this.pendingFailures.delete(pending));
        this.pendingFailures.add(pending);
      });

      this.workerInstance = worker;
    }).catch((err) => {
      console.error('Failed to initialize BullMQ Worker:', err.message);
    });
  }

  public async getPendingCount(): Promise<number> {
    if (!this.queueInstance) return 0;
    try {
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      const count = await (this.queueInstance as any).getWaitingCount();
      return Number(count) || 0;
    } catch {
      return 0;
    }
  }

  /**
   * Graceful shutdown: stops fetching jobs and waits for active ones. Waiting, delayed and
   * retrying jobs stay in Redis for the next worker. If the timeout is hit, unfinished jobs
   * are picked up again by another worker once BullMQ detects them as stalled.
   */
  public close(timeoutMs = 30000): Promise<void> {
    this.closePromise ??= this.shutdown(timeoutMs);
    return this.closePromise;
  }

  private async shutdown(timeoutMs: number): Promise<void> {
    if (this.workerPromise) {
      await this.workerPromise.catch(() => {});
    }
    if (this.workerInstance) {
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      const worker = this.workerInstance as any;
      this.workerInstance = undefined;
      try {
        let deadline: NodeJS.Timeout | undefined;
        const finished = await Promise.race([
          worker.close().then(() => true),
          new Promise<boolean>((resolve) => {
            deadline = setTimeout(() => resolve(false), Math.max(0, timeoutMs));
          }),
        ]);
        clearTimeout(deadline);
        if (!finished) {
          console.warn(`BullMQ worker did not finish its active jobs within ${timeoutMs}ms; disconnecting`);
        }
        if (typeof worker.disconnect === 'function') {
          await worker.disconnect();
        }
      } catch {}
      await Promise.all(this.pendingFailures);
    }
    if (this.queueInstance) {
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      const queue = this.queueInstance as any;
      this.queueInstance = undefined;
      try {
        await queue.close();
        if (typeof queue.disconnect === 'function') {
          await queue.disconnect();
        }
      } catch {}
    }
  }
}
