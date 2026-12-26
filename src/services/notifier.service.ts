import { EventEmitter } from 'node:events';
import { NotifierConfig } from '../types/config.js';
import {
  ChannelDeliveryResult,
  NotificationPayload,
  NotificationResult,
  NotificationStatus,
  DispatchResult,
} from '../types/notification.js';
import { IProvider } from '../types/provider.js';
import { IQueueEngine, JobContext, JobEnqueueOptions, NotificationJob, RetryPolicy } from '../types/queue.js';
import { notificationPayloadSchema } from '../validations/schemas.js';
import { InMemoryQueueEngine } from '../engines/queue/in-memory-queue.js';
import { BullMQQueueEngine } from '../engines/queue/bullmq-queue.js';
import {
  InMemoryDeduplicationEngine,
  RedisDeduplicationEngine,
  IDeduplicationEngine,
} from '../engines/deduplication.js';
import {
  InMemoryTokenBucketRateLimiter,
  RedisTokenBucketRateLimiter,
  IRateLimiterEngine,
} from '../engines/rate-limiter.js';
import { TemplateEngine, NotificationTemplate } from '../engines/template-engine.js';
import { QuietHoursEngine } from '../engines/quiet-hours.js';
import { DigestEngine } from '../engines/digest-engine.js';
import {
  InMemoryDeadLetterQueue,
  RedisDeadLetterQueue,
  IDeadLetterQueue,
  DeadLetterEntry,
} from '../engines/dead-letter-queue.js';
import { FallbackRouter } from './fallback-router.js';
import { DefaultLogger, Logger } from '../utils/logger.js';

export interface NotifierEventMap {
  dispatched: (result: DispatchResult, payload: NotificationPayload) => void;
  delivered: (result: NotificationResult, payload: NotificationPayload) => void;
  failed: (result: NotificationResult, payload: NotificationPayload) => void;
  suppressed: (event: { reason: NotificationStatus; payload: NotificationPayload }) => void;
  dead_letter: (entry: DeadLetterEntry) => void;
}

/** Outcome of one delivery attempt, merged with what earlier attempts already delivered */
interface DeliveryOutcome {
  results: ChannelDeliveryResult[];
  isFallbackUsed: boolean;
  /** Set while at least one requested channel is undelivered and no fallback covered for it */
  error?: string;
}

/** Fails the queue job after its dead letter entry has already been recorded */
class DeliveryExhaustedError extends Error {
  public override readonly name = 'DeliveryExhaustedError';
}

export class Notifier extends EventEmitter {
  private readonly config: NotifierConfig;
  private readonly queueEngine: IQueueEngine;
  private readonly deduplication: IDeduplicationEngine;
  private readonly rateLimiter: IRateLimiterEngine;
  private readonly templateEngine: TemplateEngine;
  private readonly quietHours: QuietHoursEngine;
  private readonly digestEngine: DigestEngine;
  private readonly deadLetterQueue: IDeadLetterQueue;
  private readonly router: FallbackRouter;
  private readonly logger: Logger;
  private readonly registeredProviders: IProvider[] = [];
  private readonly inFlight = new Set<Promise<unknown>>();
  private isClosed = false;
  private closePromise?: Promise<void>;

  constructor(config: NotifierConfig = {}) {
    super();
    this.config = config;
    this.logger = new DefaultLogger();

    const isRedis = config.mode === 'redis' && Boolean(config.redis);

    // 1. Initialize Queue Engine
    if (isRedis && config.redis) {
      this.queueEngine = new BullMQQueueEngine(config.redis, config.maxConcurrency ?? 10);
    } else {
      this.queueEngine = new InMemoryQueueEngine(
        config.maxConcurrency ?? 10,
        config.maxQueueSize ?? 10000
      );
    }

    // 2. Initialize Distributed or In-Memory State Engines
    if (isRedis && config.redis) {
      this.deduplication =
        config.deduplicationEngine ??
        new RedisDeduplicationEngine(config.redis, {
          ttlSeconds: config.deduplication?.ttlSeconds,
        });

      this.rateLimiter =
        config.rateLimiterEngine ??
        new RedisTokenBucketRateLimiter(config.redis, {
          maxPerWindow: config.rateLimit?.maxPerWindow,
          windowSeconds: config.rateLimit?.windowSeconds,
        });

      this.deadLetterQueue =
        config.deadLetterQueue ??
        new RedisDeadLetterQueue(config.redis, {
          maxStored: config.deadLetter?.maxStored,
        });
    } else {
      this.deduplication =
        config.deduplicationEngine ??
        new InMemoryDeduplicationEngine({
          ttlSeconds: config.deduplication?.ttlSeconds ?? 300,
        });

      this.rateLimiter =
        config.rateLimiterEngine ??
        new InMemoryTokenBucketRateLimiter(
          config.rateLimit?.maxPerWindow ?? 10,
          config.rateLimit?.windowSeconds ?? 60
        );

      this.deadLetterQueue =
        config.deadLetterQueue ??
        new InMemoryDeadLetterQueue(config.deadLetter?.maxStored ?? 1000);
    }

    this.templateEngine = new TemplateEngine();
    this.quietHours = new QuietHoursEngine(config.quietHours);
    this.digestEngine = new DigestEngine(
      config.digest?.enabled ?? false,
      config.digest?.windowSeconds ?? 120
    );
    this.router = new FallbackRouter();

    // 3. Register custom dead letter listener and emit 'dead_letter' event
    this.deadLetterQueue.onDeadLetter((entry) => {
      this.safeEmit('dead_letter', entry);
      if (config.deadLetter?.onDeadLetter) {
        const error = new Error(entry.error.message);
        error.stack = entry.error.stack;
        return config.deadLetter.onDeadLetter(entry.job, error);
      }
      return undefined;
    });

    // 4. Jobs the worker could not settle itself: shutdown leftovers, repeated stalls
    this.queueEngine.setFailureHandler(async (job, err) => {
      if (err instanceof DeliveryExhaustedError) return;
      if (job.attemptsMade === 0) {
        await this.releaseIdempotencyKey(job.payload);
      }
      await this.recordDeadLetter(job, err);
    });

    // 5. Register Initial Providers
    if (config.providers && config.providers.length > 0) {
      for (const provider of config.providers) {
        this.registerProvider(provider);
      }
    }

    // 6. Hook up Digest Flush Handler
    this.digestEngine.setFlushCallback((recipientId, payloads) =>
      this.track(this.sendDigests(recipientId, payloads))
    );

    // 7. Hook up Queue Worker Processor
    this.queueEngine.process((payload, job) => this.processJob(payload, job));
  }

  /**
   * Preflight checks: schema validation, template resolution, topic subscriptions,
   * channel preferences, idempotency/deduplication, and rate limiting.
   */
  private async preflight(
    payloadInput: NotificationPayload,
    options: { skipRateLimit?: boolean } = {}
  ): Promise<{
    payload: NotificationPayload;
    isDuplicate?: boolean;
    isRateLimited?: boolean;
    isUnsubscribed?: boolean;
  }> {
    // 1. Zod schema validation
    const parsed = notificationPayloadSchema.safeParse(payloadInput);
    if (!parsed.success) {
      const errorMsg = parsed.error.issues
        .map((i) => `${i.path.join('.')}: ${i.message}`)
        .join(', ');
      throw new Error(`Invalid notification payload: ${errorMsg}`);
    }

    const payload = { ...parsed.data } as NotificationPayload;

    // 2. Template resolution if templateId is specified
    if (payload.templateId) {
      const targetLocale = payload.locale || payload.recipient.locale;
      const rendered = this.templateEngine.render(
        payload.templateId,
        payload.variables,
        targetLocale
      );
      payload.title = payload.title || rendered.title;
      payload.body = payload.body || rendered.body;
      if (rendered.defaultChannels && (!payload.channels || payload.channels.length === 0)) {
        payload.channels = rendered.defaultChannels;
      }
      if (rendered.data) {
        payload.data = { ...rendered.data, ...payload.data };
      }
    }

    // 3. User Topic / Category Preference check
    const topic = payload.topic || payload.category;
    const isCritical =
      payload.priority === 'HIGH' || topic === 'security' || topic === 'transactional';

    if (topic && payload.recipient.preferences) {
      const topicsMap =
        payload.recipient.preferences.topics || payload.recipient.preferences.categories;
      if (topicsMap && topicsMap[topic] === false && !isCritical) {
        this.logger.info(
          `Suppressed notification ${payload.id}: Recipient ${payload.recipient.id} opted out of topic "${topic}"`
        );
        return { payload, isUnsubscribed: true };
      }
    }

    // Channel opt-outs apply to primary and fallback channels alike
    const blocked = new Set(payload.recipient.preferences?.blockedChannels);
    if (blocked.size > 0) {
      payload.channels = payload.channels.filter((ch) => !blocked.has(ch));
      payload.fallbackChannels = payload.fallbackChannels?.filter((ch) => !blocked.has(ch));
      if (payload.channels.length === 0) {
        this.logger.info(
          `Suppressed notification ${payload.id}: Recipient ${payload.recipient.id} blocked every requested channel`
        );
        return { payload, isUnsubscribed: true };
      }
    }

    // 4. Check Deduplication (Idempotency Key)
    if (this.config.deduplication?.enabled !== false && payload.idempotencyKey) {
      let isDupe = false;
      if (this.deduplication.checkAndRecord) {
        isDupe = await this.deduplication.checkAndRecord(payload.idempotencyKey);
      } else {
        isDupe = await this.deduplication.isDuplicate(payload.idempotencyKey);
        if (!isDupe) {
          await this.deduplication.record(payload.idempotencyKey);
        }
      }

      if (isDupe) {
        this.logger.warn(`Suppressed duplicate notification with key "${payload.idempotencyKey}"`);
        return { payload, isDuplicate: true };
      }
    }

    // 5. Check Rate Limiter
    if (this.config.rateLimit?.enabled !== false && !options.skipRateLimit) {
      let rateCheck;
      try {
        rateCheck = await this.rateLimiter.consume(payload.recipient.id);
      } catch (err) {
        await this.releaseIdempotencyKey(payload);
        throw err;
      }
      if (!rateCheck.allowed) {
        // Nothing was accepted, so a later retry with the same key must not count as a duplicate
        await this.releaseIdempotencyKey(payload);
        this.logger.warn(
          `Rate limit exceeded for recipient "${payload.recipient.id}". Retry after ${rateCheck.retryAfterSeconds}s`
        );
        return { payload, isRateLimited: true };
      }
    }

    return { payload };
  }

  /**
   * Asynchronous non-blocking dispatch:
   * Validates pre-flight rules, pushes to the queue (BullMQ or InMemory),
   * and immediately returns a DispatchResult with stable jobId.
   */
  public async dispatch(payloadInput: NotificationPayload): Promise<DispatchResult> {
    if (this.isClosed) {
      throw new Error('Notifier is closed and cannot dispatch notifications');
    }
    return await this.track(
      this.queueNotification(payloadInput, this.getFutureScheduledAt(payloadInput))
    );
  }

  /** payload.scheduledAt if it is still ahead; a time in the past means "send now" */
  private getFutureScheduledAt(payload: NotificationPayload): Date | undefined {
    const at = payload?.scheduledAt;
    return at instanceof Date && at.getTime() > Date.now() ? at : undefined;
  }

  /**
   * Shared path of dispatch() and schedule(). A scheduled notification consumes the rate limit
   * when it is due, not when it is scheduled.
   */
  private async queueNotification(
    payloadInput: NotificationPayload,
    scheduleAt?: Date
  ): Promise<DispatchResult> {
    const isScheduled = scheduleAt !== undefined;
    const { payload, isDuplicate, isRateLimited, isUnsubscribed } = await this.preflight(
      payloadInput,
      { skipRateLimit: isScheduled }
    );

    if (isDuplicate) {
      const result: DispatchResult = {
        jobId: payload.id,
        notificationId: payload.id,
        status: 'SKIPPED_DUPLICATE',
        enqueuedAt: new Date(),
        idempotencyKey: payload.idempotencyKey,
      };
      this.emit('suppressed', { reason: 'SKIPPED_DUPLICATE', payload });
      this.emit('dispatched', result, payload);
      return result;
    }

    if (isRateLimited) {
      const result: DispatchResult = {
        jobId: payload.id,
        notificationId: payload.id,
        status: 'RATE_LIMITED',
        enqueuedAt: new Date(),
      };
      this.emit('suppressed', { reason: 'RATE_LIMITED', payload });
      this.emit('dispatched', result, payload);
      return result;
    }

    if (isUnsubscribed) {
      const result: DispatchResult = {
        jobId: payload.id,
        notificationId: payload.id,
        status: 'UNSUBSCRIBED',
        enqueuedAt: new Date(),
      };
      this.emit('suppressed', { reason: 'UNSUBSCRIBED', payload });
      this.emit('dispatched', result, payload);
      return result;
    }

    // Check Quiet Hours at the moment the notification is due
    let scheduledFor = scheduleAt;
    let isQuietTime = false;

    if (this.config.quietHours?.enabled) {
      const quietCheck = this.quietHours.shouldSuppress(
        payload.priority,
        payload.recipient.timezone,
        payload.recipient.preferences?.quietHoursEnabled,
        scheduleAt
      );

      if (quietCheck.isQuietTime && quietCheck.resumeAt) {
        isQuietTime = true;
        scheduledFor = quietCheck.resumeAt;
      }
    }

    let jobId = payload.id;
    if (!scheduledFor && this.digestEngine.shouldDigest(payload)) {
      this.digestEngine.add(payload);
    } else {
      // Enqueue for background worker processing
      jobId = await this.enqueue(payload, {
        delayMs: scheduledFor ? Math.max(0, scheduledFor.getTime() - Date.now()) : 0,
        state: { delivered: [], rateLimitPending: isScheduled },
      });
    }

    const dispatchResult: DispatchResult = {
      jobId,
      notificationId: payload.id,
      status: isQuietTime ? 'SCHEDULED_QUIET_HOURS' : 'QUEUED',
      enqueuedAt: new Date(),
      scheduledFor,
      idempotencyKey: payload.idempotencyKey,
    };

    this.emit('dispatched', dispatchResult, payload);
    return dispatchResult;
  }

  /**
   * Direct synchronous send: waits for third-party providers to deliver
   * and returns full execution result immediately.
   */
  public async sendSync(payloadInput: NotificationPayload): Promise<NotificationResult> {
    if (this.isClosed) {
      throw new Error('Notifier is closed and cannot send notifications');
    }
    return await this.track(this.sendNow(payloadInput));
  }

  private async sendNow(payloadInput: NotificationPayload): Promise<NotificationResult> {
    const scheduledAt = this.getFutureScheduledAt(payloadInput);
    if (scheduledAt) {
      const queued = await this.queueNotification(payloadInput, scheduledAt);
      return {
        notificationId: queued.notificationId,
        jobId: queued.jobId,
        status: queued.status,
        channelsAttempted: [],
        channelResults: [],
        isFallbackUsed: false,
        suppressedUntil:
          queued.status === 'SCHEDULED_QUIET_HOURS' ? queued.scheduledFor : undefined,
        idempotencyKey: queued.idempotencyKey,
      };
    }

    const { payload, isDuplicate, isRateLimited, isUnsubscribed } = await this.preflight(
      payloadInput
    );

    if (isDuplicate) {
      const result: NotificationResult = {
        notificationId: payload.id,
        status: 'SKIPPED_DUPLICATE',
        channelsAttempted: [],
        channelResults: [],
        isFallbackUsed: false,
        idempotencyKey: payload.idempotencyKey,
      };
      this.emit('suppressed', { reason: 'SKIPPED_DUPLICATE', payload });
      return result;
    }

    if (isRateLimited) {
      const result: NotificationResult = {
        notificationId: payload.id,
        status: 'RATE_LIMITED',
        channelsAttempted: [],
        channelResults: [],
        isFallbackUsed: false,
      };
      this.emit('suppressed', { reason: 'RATE_LIMITED', payload });
      return result;
    }

    if (isUnsubscribed) {
      const result: NotificationResult = {
        notificationId: payload.id,
        status: 'UNSUBSCRIBED',
        channelsAttempted: [],
        channelResults: [],
        isFallbackUsed: false,
      };
      this.emit('suppressed', { reason: 'UNSUBSCRIBED', payload });
      return result;
    }

    // Check Quiet Hours
    if (this.config.quietHours?.enabled) {
      const quietCheck = this.quietHours.shouldSuppress(
        payload.priority,
        payload.recipient.timezone,
        payload.recipient.preferences?.quietHoursEnabled
      );

      if (quietCheck.isQuietTime && quietCheck.resumeAt) {
        const delayMs = Math.max(0, quietCheck.resumeAt.getTime() - Date.now());
        this.logger.info(
          `Quiet hours active for recipient ${payload.recipient.id}. Scheduled for ${quietCheck.resumeAt.toISOString()}`
        );
        const jobId = await this.enqueue(payload, { delayMs });

        return {
          notificationId: payload.id,
          jobId,
          status: 'SCHEDULED_QUIET_HOURS',
          channelsAttempted: [],
          channelResults: [],
          isFallbackUsed: false,
          suppressedUntil: quietCheck.resumeAt,
        };
      }
    }

    // Check Digest Engine (batching)
    if (this.digestEngine.shouldDigest(payload)) {
      this.digestEngine.add(payload);
      return {
        notificationId: payload.id,
        status: 'QUEUED',
        channelsAttempted: [],
        channelResults: [],
        isFallbackUsed: false,
      };
    }

    // Execute synchronous delivery through Fallback Router
    return await this.deliverDirect(payload);
  }

  /**
   * Main send method (backward-compatible):
   * By default executes delivery, or if options.async is true, dispatches to queue.
   */
  public async send(
    payloadInput: NotificationPayload,
    options?: { async?: boolean }
  ): Promise<NotificationResult | DispatchResult> {
    if (options?.async) {
      return await this.dispatch(payloadInput);
    }
    return await this.sendSync(payloadInput);
  }

  private async sendDigests(recipientId: string, payloads: NotificationPayload[]): Promise<void> {
    this.logger.info(`Flushing digest batch of ${payloads.length} items for recipient ${recipientId}`);
    for (const digest of this.buildDigests(recipientId, payloads)) {
      try {
        await this.enqueue(digest);
      } catch (err) {
        this.logger.warn(`Could not queue digest ${digest.id}, delivering directly`, {
          error: String(err),
        });
        await this.deliverDirect(digest);
      }
    }
  }

  /**
   * Combines notifications that go to the same place (channels, fallbacks and webhook URL), so
   * every item reaches exactly the channels it asked for. A lone item is sent unchanged.
   */
  private buildDigests(recipientId: string, payloads: NotificationPayload[]): NotificationPayload[] {
    const webhookUrlOf = (p: NotificationPayload) => p.metadata?.webhookUrl || p.data?.webhookUrl;
    const groups = new Map<string, NotificationPayload[]>();
    for (const payload of payloads) {
      const route = JSON.stringify([
        [...payload.channels].sort(),
        payload.fallbackChannels ?? [],
        webhookUrlOf(payload) ?? null,
      ]);
      const group = groups.get(route);
      if (group) group.push(payload);
      else groups.set(route, [payload]);
    }

    const now = Date.now();
    return [...groups.values()].map((items, index) => {
      if (items.length === 1) return items[0];
      // The newest item carries the most recent contact details
      const { recipient, channels, fallbackChannels } = items[items.length - 1];
      const webhookUrl = webhookUrlOf(items[0]);
      return {
        id: `digest_${now}_${index}_${recipientId}`,
        recipient,
        channels,
        fallbackChannels,
        priority: 'NORMAL',
        title: `You have ${items.length} updates`,
        body: items.map((p) => p.title || p.body).filter(Boolean).join('\n'),
        data: { count: items.length, itemIds: items.map((p) => p.id) },
        metadata: webhookUrl ? { webhookUrl } : undefined,
      };
    });
  }

  /** Queue worker: delivers what is still outstanding and throws to request another attempt */
  private async processJob(payload: NotificationPayload, job: JobContext): Promise<void> {
    const state = { ...job.state, delivered: [...job.state.delivered] };

    if (state.rateLimitPending) {
      if (this.config.rateLimit?.enabled !== false) {
        const rateCheck = await this.rateLimiter.consume(payload.recipient.id);
        if (!rateCheck.allowed) {
          // The caller is long gone, so postpone instead of dropping the notification
          await this.queueEngine.enqueue(payload, {
            delayMs: Math.max(1, rateCheck.retryAfterSeconds) * 1000,
            retryPolicy: this.getRetryPolicy(),
            state,
          });
          return;
        }
      }
      state.rateLimitPending = false;
      await job.saveState(state);
    }

    const outcome = await this.attemptDelivery(payload, state.delivered, async (result) => {
      state.delivered.push(result);
      try {
        await job.saveState({ ...state, delivered: [...state.delivered] });
      } catch (err) {
        this.logger.warn(`Could not save delivery progress of ${payload.id}`, { error: String(err) });
      }
    });

    if (outcome.error && job.attempt < job.maxAttempts) {
      this.logger.warn(
        `Attempt ${job.attempt}/${job.maxAttempts} failed for notification ${payload.id}: ${outcome.error}`
      );
      throw new Error(outcome.error);
    }

    await this.settle(payload, outcome, {
      id: payload.id,
      payload,
      attemptsMade: job.attempt,
      maxAttempts: job.maxAttempts,
      enqueuedAt: job.enqueuedAt,
      state,
    });

    if (outcome.error) {
      throw new DeliveryExhaustedError(outcome.error);
    }
  }

  /** Single delivery attempt whose result goes straight back to the caller */
  private async deliverDirect(payload: NotificationPayload): Promise<NotificationResult> {
    const delivered: ChannelDeliveryResult[] = [];
    const enqueuedAt = Date.now();
    const outcome = await this.attemptDelivery(payload, [], async (result) => {
      delivered.push(result);
    });
    return await this.settle(payload, outcome, {
      id: payload.id,
      payload,
      attemptsMade: 1,
      maxAttempts: 1,
      enqueuedAt,
      state: { delivered },
    });
  }

  /**
   * Sends to every channel that has not been delivered yet. Fallback channels are only tried
   * when no primary channel was delivered, in this or an earlier attempt.
   */
  private async attemptDelivery(
    payload: NotificationPayload,
    alreadyDelivered: readonly ChannelDeliveryResult[],
    onDelivered: (result: ChannelDeliveryResult) => Promise<void>
  ): Promise<DeliveryOutcome> {
    const before = [...alreadyDelivered];
    const deliveredChannels = new Set(before.map((r) => r.channel));
    const isFallback = (r: ChannelDeliveryResult) => !payload.channels.includes(r.channel);

    if (before.some(isFallback)) {
      return { results: before, isFallbackUsed: true };
    }

    const { results, isFallbackUsed } = await this.router.deliverWithFallback(
      payload,
      payload.channels.filter((ch) => !deliveredChannels.has(ch)),
      before.length > 0 ? [] : payload.fallbackChannels,
      onDelivered
    );

    const isCovered = results.some((r) => r.success && isFallback(r));
    const firstFailure = results.find((r) => !r.success);
    return {
      results: [...before, ...results],
      isFallbackUsed,
      error:
        firstFailure && !isCovered
          ? firstFailure.error || 'All channel attempts failed'
          : undefined,
    };
  }

  /** Final bookkeeping once no further attempt will be made: DLQ, idempotency key and events */
  private async settle(
    payload: NotificationPayload,
    outcome: DeliveryOutcome,
    job: NotificationJob
  ): Promise<NotificationResult> {
    const { results, isFallbackUsed } = outcome;
    const anySuccess = results.some((r) => r.success);
    const allSuccess = results.length > 0 && results.every((r) => r.success);

    const notificationResult: NotificationResult = {
      notificationId: payload.id,
      status: allSuccess ? 'SENT' : anySuccess ? 'PARTIALLY_DELIVERED' : 'FAILED',
      channelsAttempted: results.map((r) => r.channel),
      channelResults: results,
      deliveredAt: anySuccess ? new Date() : undefined,
      isFallbackUsed,
      idempotencyKey: payload.idempotencyKey,
    };

    if (!anySuccess) {
      await this.releaseIdempotencyKey(payload);
    }
    if (outcome.error) {
      await this.recordDeadLetter(job, new Error(outcome.error));
    }

    this.safeEmit(anySuccess ? 'delivered' : 'failed', notificationResult, payload);
    return notificationResult;
  }

  /** Stores the undelivered part of a job, so replaying the entry cannot repeat a delivery */
  private async recordDeadLetter(job: NotificationJob, error: Error): Promise<void> {
    if (this.config.deadLetter?.enabled === false) {
      this.logger.error(`Notification ${job.payload.id} was not fully delivered`, error);
      return;
    }

    const delivered = new Set(job.state?.delivered.map((r) => r.channel));
    const payload =
      delivered.size > 0
        ? {
            ...job.payload,
            channels: job.payload.channels.filter((ch) => !delivered.has(ch)),
            fallbackChannels: undefined,
          }
        : job.payload;

    try {
      await this.deadLetterQueue.push({ ...job, id: payload.id, payload }, error);
    } catch (err) {
      this.logger.error(
        `Could not store dead letter for notification ${payload.id} (${error.message})`,
        err instanceof Error ? err : new Error(String(err))
      );
    }
  }

  private async enqueue(
    payload: NotificationPayload,
    options: JobEnqueueOptions = {}
  ): Promise<string> {
    try {
      return await this.queueEngine.enqueue(payload, {
        retryPolicy: this.getRetryPolicy(),
        ...options,
      });
    } catch (err) {
      // The notification was not accepted, so the caller must be able to retry it
      await this.releaseIdempotencyKey(payload);
      throw err;
    }
  }

  private getRetryPolicy(): RetryPolicy {
    const { defaultRetryPolicy, deadLetter } = this.config;
    const maxAttempts =
      defaultRetryPolicy?.maxAttempts ??
      (deadLetter?.maxRetries !== undefined ? deadLetter.maxRetries + 1 : 3);
    return {
      maxAttempts: Math.max(1, maxAttempts),
      backoffMs: defaultRetryPolicy?.backoffMs ?? 1000,
      backoffFactor: defaultRetryPolicy?.backoffFactor ?? 2,
    };
  }

  private async releaseIdempotencyKey(payload: NotificationPayload): Promise<void> {
    if (this.config.deduplication?.enabled === false || !payload.idempotencyKey) return;
    try {
      await this.deduplication.release?.(payload.idempotencyKey);
    } catch (err) {
      this.logger.warn(`Could not release idempotency key "${payload.idempotencyKey}"`, {
        error: String(err),
      });
    }
  }

  /** A throwing listener must not turn a finished delivery into a failed one */
  private safeEmit<K extends keyof NotifierEventMap>(
    event: K,
    ...args: Parameters<NotifierEventMap[K]>
  ): void {
    try {
      this.emit(event, ...args);
    } catch (err) {
      this.logger.error(
        `Listener for "${event}" threw`,
        err instanceof Error ? err : new Error(String(err))
      );
    }
  }

  /** Lets close() wait for calls that are still running */
  private async track<T>(operation: Promise<T>): Promise<T> {
    this.inFlight.add(operation);
    try {
      return await operation;
    } finally {
      this.inFlight.delete(operation);
    }
  }

  /**
   * Send multiple notifications with controlled parallel concurrency pool
   */
  public async sendBulk(
    payloads: NotificationPayload[],
    options: { concurrency?: number; async?: boolean } = {}
  ): Promise<(NotificationResult | DispatchResult)[]> {
    const concurrency = Math.max(1, options.concurrency ?? 5);
    const results: (NotificationResult | DispatchResult)[] = new Array(payloads.length);
    let index = 0;

    const worker = async () => {
      while (index < payloads.length) {
        const currentIndex = index++;
        const payload = payloads[currentIndex];
        if (options.async) {
          results[currentIndex] = await this.dispatch(payload);
        } else {
          results[currentIndex] = await this.sendSync(payload);
        }
      }
    };

    const workers = Array.from(
      { length: Math.min(concurrency, payloads.length) },
      () => worker()
    );
    await Promise.all(workers);

    return results;
  }

  /**
   * Schedule a notification for future delivery. Runs the same checks as dispatch(); a
   * suppressed notification is not queued and is reported through the 'suppressed' event.
   */
  public async schedule(
    payload: NotificationPayload,
    dateOrDelayMs: Date | number
  ): Promise<string> {
    if (this.isClosed) {
      throw new Error('Notifier is closed and cannot schedule notifications');
    }

    const dueAt =
      typeof dateOrDelayMs === 'number' ? Date.now() + dateOrDelayMs : dateOrDelayMs.getTime();
    if (!Number.isFinite(dueAt)) {
      throw new Error('Invalid schedule time');
    }

    const scheduleAt = new Date(Math.max(Date.now(), dueAt));
    const result = await this.track(this.queueNotification(payload, scheduleAt));
    return result.jobId;
  }

  public registerProvider(provider: IProvider): void {
    this.router.registerProvider(provider);
    this.registeredProviders.push(provider);
    this.logger.info(`Registered provider "${provider.name}" for channel "${provider.channel}"`);
  }

  public registerTemplate(template: NotificationTemplate): void {
    this.templateEngine.register(template);
    this.logger.info(`Registered notification template "${template.id}"`);
  }

  public registerTemplates(templates: NotificationTemplate[]): void {
    this.templateEngine.registerBatch(templates);
  }

  public getDeadLetterQueue(): IDeadLetterQueue {
    return this.deadLetterQueue;
  }

  public override on<K extends keyof NotifierEventMap>(event: K, listener: NotifierEventMap[K]): this;
  public override on(event: string | symbol, listener: (...args: any[]) => void): this {
    return super.on(event, listener);
  }

  public override once<K extends keyof NotifierEventMap>(event: K, listener: NotifierEventMap[K]): this;
  public override once(event: string | symbol, listener: (...args: any[]) => void): this {
    return super.once(event, listener);
  }

  public override emit<K extends keyof NotifierEventMap>(
    event: K,
    ...args: Parameters<NotifierEventMap[K]>
  ): boolean;
  public override emit(event: string | symbol, ...args: any[]): boolean {
    return super.emit(event, ...args);
  }

  /**
   * Graceful shutdown: rejects new work, then waits up to shutdownTimeoutMs for running sends,
   * buffered digests and queued jobs before releasing connections.
   */
  public close(): Promise<void> {
    this.closePromise ??= this.shutdown();
    return this.closePromise;
  }

  private async shutdown(): Promise<void> {
    this.isClosed = true;
    const deadline = Date.now() + (this.config.shutdownTimeoutMs ?? 30000);

    await this.waitUntil(Promise.allSettled([...this.inFlight]), deadline);
    await this.waitUntil(this.digestEngine.flushAll(), deadline);
    this.digestEngine.destroy();
    await this.queueEngine.close(Math.max(0, deadline - Date.now()));

    if (this.deduplication.close) {
      await this.deduplication.close();
    }
    if (this.rateLimiter.close) {
      await this.rateLimiter.close();
    }
    if (this.deadLetterQueue.close) {
      await this.deadLetterQueue.close();
    }

    // Close all registered providers
    for (const provider of this.registeredProviders) {
      if ('close' in provider && typeof (provider as any).close === 'function') {
        try {
          await (provider as any).close();
        } catch {
          // Safe guard during shutdown
        }
      }
    }

    // Last, so that events of the final deliveries still reach their listeners
    this.removeAllListeners();
  }

  private async waitUntil(work: Promise<unknown>, deadline: number): Promise<void> {
    let timer: NodeJS.Timeout | undefined;
    try {
      await Promise.race([
        work,
        new Promise((resolve) => {
          timer = setTimeout(resolve, Math.max(0, deadline - Date.now()));
        }),
      ]);
    } catch (err) {
      this.logger.error(
        'Error while finishing work during shutdown',
        err instanceof Error ? err : new Error(String(err))
      );
    } finally {
      clearTimeout(timer);
    }
  }
}
