import { ChannelDeliveryResult, NotificationPayload } from './notification.js';

export interface RetryPolicy {
  maxAttempts: number;
  backoffMs: number;
  backoffFactor: number;
}

/**
 * Delivery progress stored with a job, so a retry (or another worker picking the job up
 * after a crash) never re-sends a channel that has already been delivered.
 */
export interface DeliveryState {
  /** Successful channel deliveries so far */
  delivered: ChannelDeliveryResult[];
  /** The recipient's rate limit still has to be checked when the job runs (scheduled jobs) */
  rateLimitPending?: boolean;
}

export interface JobEnqueueOptions {
  priority?: number; // 1 (Highest) to 10 (Lowest)
  delayMs?: number;
  retryPolicy?: RetryPolicy;
  state?: DeliveryState;
}

export interface NotificationJob {
  id: string;
  payload: NotificationPayload;
  attemptsMade: number;
  maxAttempts: number;
  enqueuedAt: number;
  state?: DeliveryState;
}

export interface JobContext {
  id: string;
  /** 1-based number of the attempt that is currently running */
  attempt: number;
  maxAttempts: number;
  enqueuedAt: number;
  state: DeliveryState;
  /** Persists delivery progress so that later attempts can resume from it */
  saveState(state: DeliveryState): Promise<void>;
}

/** Throwing from the handler makes the queue retry the job until maxAttempts is reached. */
export type JobHandler = (payload: NotificationPayload, job: JobContext) => Promise<void>;

export interface IQueueEngine {
  readonly mode: 'memory' | 'bullmq';

  enqueue(payload: NotificationPayload, options?: JobEnqueueOptions): Promise<string>;

  process(handler: JobHandler): void;

  /** Called for jobs that failed permanently or could not be delivered before shutdown */
  setFailureHandler(handler: (job: NotificationJob, error: Error) => Promise<void>): void;

  /** Stops accepting jobs and waits up to timeoutMs for running work to finish */
  close(timeoutMs?: number): Promise<void>;

  getPendingCount(): Promise<number>;
}
