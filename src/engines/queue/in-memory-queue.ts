import { IQueueEngine, JobEnqueueOptions, JobHandler, NotificationJob, RetryPolicy } from '../../types/queue.js';
import { NotificationPayload } from '../../types/notification.js';
import { MinHeap } from '../../utils/min-heap.js';
import { calculateFullJitterBackoff } from '../../utils/backoff.js';

interface InternalJobItem {
  job: NotificationJob;
  priorityScore: number; // 1 (Highest) to 10 (Lowest)
  executeAt: number;     // Timestamp in ms
  retryPolicy: RetryPolicy;
}

export class InMemoryQueueEngine implements IQueueEngine {
  public readonly mode = 'memory' as const;

  // Binary Min-Heap: provides O(log N) scheduling operations
  private readonly heap = new MinHeap<InternalJobItem>();
  private isClosed = false;
  private isTerminated = false;
  private closePromise?: Promise<void>;
  private onDrained?: () => void;
  private handler?: JobHandler;
  private onJobFailed?: (job: NotificationJob, error: Error) => Promise<void>;
  private readonly activeJobs = new Set<InternalJobItem>();
  private readonly maxConcurrency: number;
  private readonly maxQueueSize: number;
  private timer: NodeJS.Timeout | null = null;

  constructor(maxConcurrency = 10, maxQueueSize = 10000) {
    this.maxConcurrency = Math.max(1, maxConcurrency);
    this.maxQueueSize = Math.max(1, maxQueueSize);
  }

  public setFailureHandler(handler: (job: NotificationJob, error: Error) => Promise<void>): void {
    this.onJobFailed = handler;
  }

  public async enqueue(payload: NotificationPayload, options: JobEnqueueOptions = {}): Promise<string> {
    if (this.isClosed) {
      throw new Error('Queue engine is closed and cannot accept new jobs');
    }

    if (this.heap.size() >= this.maxQueueSize) {
      throw new Error(`In-memory queue capacity exceeded (limit: ${this.maxQueueSize})`);
    }

    const retryPolicy: RetryPolicy = options.retryPolicy || {
      maxAttempts: 3,
      backoffMs: 1000,
      backoffFactor: 2,
    };

    const jobId = payload.id || `job_${Date.now()}_${Math.random().toString(36).slice(2, 9)}`;
    const now = Date.now();
    const delayMs = Math.max(0, options.delayMs ?? 0);

    // Priority mapping: HIGH = 1, NORMAL = 5, LOW = 10
    const priorityScore = options.priority ?? (payload.priority === 'HIGH' ? 1 : payload.priority === 'LOW' ? 10 : 5);

    const jobItem: InternalJobItem = {
      job: {
        id: jobId,
        payload,
        attemptsMade: 0,
        maxAttempts: retryPolicy.maxAttempts,
        enqueuedAt: now,
        state: options.state ?? { delivered: [] },
      },
      priorityScore,
      executeAt: now + delayMs,
      retryPolicy,
    };

    // Priority for min-heap: primary key is executeAt, secondary key is priorityScore
    this.heap.insert(jobItem, this.getHeapKey(jobItem));
    this.scheduleNextTick();

    return jobId;
  }

  public process(handler: JobHandler): void {
    this.handler = handler;
    this.scheduleNextTick();
  }

  public async getPendingCount(): Promise<number> {
    return this.heap.size() + this.activeJobs.size;
  }

  /**
   * Graceful shutdown: runs everything that is due (including pending retries) and waits for
   * active jobs. Memory does not survive the process, so jobs that cannot run in time are
   * handed to the failure handler (DLQ) instead of being dropped silently.
   */
  public close(timeoutMs = 30000): Promise<void> {
    this.closePromise ??= this.drain(timeoutMs);
    return this.closePromise;
  }

  private async drain(timeoutMs: number): Promise<void> {
    this.isClosed = true;

    // Jobs scheduled for the future will not become due during shutdown
    const now = Date.now();
    const runnable: InternalJobItem[] = [];
    const notDue: InternalJobItem[] = [];
    while (!this.heap.isEmpty()) {
      const item = this.heap.pop()!;
      const isFuture = item.job.attemptsMade === 0 && item.executeAt > now;
      (isFuture || !this.handler ? notDue : runnable).push(item);
    }
    for (const item of runnable) {
      this.heap.insert(item, this.getHeapKey(item));
    }

    if (runnable.length > 0 || this.activeJobs.size > 0) {
      await new Promise<void>((resolve) => {
        const deadline = setTimeout(resolve, Math.max(0, timeoutMs));
        this.onDrained = () => {
          clearTimeout(deadline);
          resolve();
        };
        this.scheduleNextTick();
      });
    }

    this.isTerminated = true;
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }

    for (const item of notDue) {
      await this.reportFailure(item.job, new Error('Queue closed before the scheduled delivery time'));
    }
    for (const item of this.activeJobs) {
      await this.reportFailure(
        item.job,
        new Error('Shutdown timed out while the job was running; it may have been delivered')
      );
    }
    while (!this.heap.isEmpty()) {
      await this.reportFailure(
        this.heap.pop()!.job,
        new Error('Shutdown timed out before the job could be delivered')
      );
    }
  }

  private getHeapKey(item: InternalJobItem): number {
    // Composite sort key: timestamp (coarse) + priorityScore (fine)
    return item.executeAt + (item.priorityScore * 0.001);
  }

  private scheduleNextTick(): void {
    if (this.isTerminated || !this.handler) return;

    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }

    // All slots busy: the next job that finishes schedules the following tick
    if (this.activeJobs.size >= this.maxConcurrency) return;

    const nextItem = this.heap.peek();
    if (!nextItem) {
      if (this.activeJobs.size === 0) this.onDrained?.();
      return;
    }

    const now = Date.now();
    const delayMs = Math.max(0, nextItem.value.executeAt - now);

    if (delayMs === 0) {
      this.timer = setTimeout(() => this.processAvailableJobs(), 0);
    } else {
      this.timer = setTimeout(() => this.scheduleNextTick(), Math.min(delayMs, 30000));
    }

    // While draining, the timer has to keep the process alive until the queue is empty
    if (!this.isClosed && this.timer?.unref) {
      this.timer.unref();
    }
  }

  private processAvailableJobs(): void {
    if (this.isTerminated || !this.handler) return;

    const now = Date.now();

    while (this.activeJobs.size < this.maxConcurrency && !this.heap.isEmpty()) {
      const top = this.heap.peek();
      if (!top || top.value.executeAt > now) {
        break;
      }

      const item = this.heap.pop()!;
      this.activeJobs.add(item);

      this.executeJob(item)
        .catch(() => {})
        .finally(() => {
          this.activeJobs.delete(item);
          this.scheduleNextTick();
        });
    }

    this.scheduleNextTick();
  }

  private async executeJob(item: InternalJobItem): Promise<void> {
    const { job } = item;
    job.attemptsMade++;

    try {
      if (this.handler) {
        await this.handler(job.payload, {
          id: job.id,
          attempt: job.attemptsMade,
          maxAttempts: job.maxAttempts,
          enqueuedAt: job.enqueuedAt,
          state: job.state ?? { delivered: [] },
          saveState: async (state) => {
            job.state = state;
          },
        });
      }
    } catch (err) {
      // Shutdown timed out and this job has already been reported
      if (this.isTerminated) return;

      const error = err instanceof Error ? err : new Error(String(err));
      // Retry with AWS Standard Full Jitter Exponential Backoff
      if (job.attemptsMade < job.maxAttempts) {
        const jitteredBackoffMs = calculateFullJitterBackoff(
          job.attemptsMade,
          item.retryPolicy.backoffMs,
          undefined,
          item.retryPolicy.backoffFactor
        );
        item.executeAt = Date.now() + Math.max(200, jitteredBackoffMs);
        this.heap.insert(item, this.getHeapKey(item));
      } else {
        // Retries exhausted: forward to failure handler (DLQ)
        await this.reportFailure(job, error);
      }
    }
  }

  private async reportFailure(job: NotificationJob, error: Error): Promise<void> {
    try {
      await this.onJobFailed?.(job, error);
    } catch (handlerErr) {
      console.error(`Failure handler threw for job ${job.id}:`, handlerErr);
    }
  }
}
