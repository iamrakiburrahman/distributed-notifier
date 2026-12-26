import { describe, it } from 'node:test';
import assert from 'node:assert';
import { Redis } from 'ioredis';
import { RedisDeduplicationEngine } from '../src/engines/deduplication.js';
import { RedisTokenBucketRateLimiter } from '../src/engines/rate-limiter.js';
import { InMemoryDeadLetterQueue, RedisDeadLetterQueue } from '../src/engines/dead-letter-queue.js';
import { BullMQQueueEngine } from '../src/engines/queue/bullmq-queue.js';
import { Notifier } from '../src/services/notifier.service.js';
import { MockProvider } from '../src/providers/mock.provider.js';
import { NotificationPayload } from '../src/types/notification.js';

const REDIS_URL = process.env.REDIS_URL || 'redis://localhost:6379';

async function probeRedis(): Promise<string | undefined> {
  const client = new Redis(REDIS_URL, {
    lazyConnect: true,
    connectTimeout: 2000,
    maxRetriesPerRequest: 0,
    retryStrategy: () => null,
  });
  client.on('error', () => {});
  try {
    await client.connect();
    await client.ping();
    return undefined;
  } catch (err) {
    return `Redis is not usable (set REDIS_URL): ${(err as Error).message}`;
  } finally {
    client.disconnect();
  }
}

const redisProblem = probeRedis();

/** Skips instead of hanging when there is no Redis or it needs a password */
function redisIt(name: string, fn: () => Promise<void>): void {
  it(name, { timeout: 30000 }, async (t) => {
    const problem = await redisProblem;
    if (problem) return t.skip(problem);
    await fn();
  });
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function waitFor(condition: () => boolean, timeoutMs = 10000): Promise<void> {
  const start = Date.now();
  while (!condition()) {
    assert.ok(Date.now() - start < timeoutMs, 'Timed out waiting for condition');
    await sleep(20);
  }
}

describe('Real Redis Distributed Engines & Concurrency', () => {
  const testPrefix = `test:${Date.now()}:`;

  redisIt('should guarantee atomic deduplication across multiple independent instances', async () => {
    // Simulate Instance A and Instance B (two microservices)
    const engineA = new RedisDeduplicationEngine(REDIS_URL, {
      ttlSeconds: 60,
      keyPrefix: `${testPrefix}dedup:`,
    });
    const engineB = new RedisDeduplicationEngine(REDIS_URL, {
      ttlSeconds: 60,
      keyPrefix: `${testPrefix}dedup:`,
    });

    const idempotencyKey = `order_charge_txn_9999_${Date.now()}`;

    // Both instances attempt to register the exact same key at the exact same moment
    const [resultA, resultB] = await Promise.all([
      engineA.checkAndRecord(idempotencyKey),
      engineB.checkAndRecord(idempotencyKey),
    ]);

    // Exactly one instance must accept (false = not duplicate)
    // and the other must reject (true = is duplicate)
    const acceptedCount = (resultA === false ? 1 : 0) + (resultB === false ? 1 : 0);
    const rejectedCount = (resultA === true ? 1 : 0) + (resultB === true ? 1 : 0);

    assert.strictEqual(acceptedCount, 1, 'Exactly one instance should acquire the deduplication key');
    assert.strictEqual(rejectedCount, 1, 'The other instance should detect duplicate key atomically');

    // Clean up
    await engineA.clear();
    await engineA.close();
    await engineB.close();
  });

  redisIt('should enforce atomic token bucket rate limiting across multiple instances', async () => {
    // 5 tokens per 10 seconds
    const limiterA = new RedisTokenBucketRateLimiter(REDIS_URL, {
      maxPerWindow: 5,
      windowSeconds: 10,
      keyPrefix: `${testPrefix}rate:`,
    });
    const limiterB = new RedisTokenBucketRateLimiter(REDIS_URL, {
      maxPerWindow: 5,
      windowSeconds: 10,
      keyPrefix: `${testPrefix}rate:`,
    });

    const userKey = `user_vip_shared_${Date.now()}`;

    // Rapidly consume 7 tokens alternating across both instances
    const results = await Promise.all([
      limiterA.consume(userKey),
      limiterB.consume(userKey),
      limiterA.consume(userKey),
      limiterB.consume(userKey),
      limiterA.consume(userKey),
      limiterB.consume(userKey), // 6th request: should be blocked
      limiterA.consume(userKey), // 7th request: should be blocked
    ]);

    const allowedRequests = results.filter((r) => r.allowed);
    const blockedRequests = results.filter((r) => !r.allowed);

    assert.strictEqual(allowedRequests.length, 5, 'Exactly 5 requests should be allowed');
    assert.strictEqual(blockedRequests.length, 2, '2 requests should be rate limited');
    assert.ok(blockedRequests[0].retryAfterSeconds > 0);

    await limiterA.reset(userKey);
    await limiterA.close();
    await limiterB.close();
  });

  redisIt('should durably store and trim failed notifications in RedisDeadLetterQueue', async () => {
    const dlq = new RedisDeadLetterQueue(REDIS_URL, {
      maxStored: 3, // Capacity limit of 3
      keyPrefix: `${testPrefix}dlq:`,
    });

    // Push 4 failed jobs
    for (let i = 1; i <= 4; i++) {
      await dlq.push(
        {
          id: `failed_job_${i}`,
          payload: {
            id: `payload_${i}`,
            recipient: { id: `u_${i}` },
            channels: ['push'],
            title: `Job ${i}`,
          },
          attemptsMade: 3,
          maxAttempts: 3,
          enqueuedAt: Date.now() - (5 - i) * 1000,
        },
        new Error(`Provider timeout on attempt ${i}`)
      );
    }

    // Since maxStored is 3, count must be clamped to 3 (oldest job 1 evicted)
    const count = await dlq.count();
    assert.strictEqual(count, 3);

    const all = await dlq.getAll();
    assert.strictEqual(all.length, 3);
    // Newest job 4 should be first in zrevrange
    assert.strictEqual(all[0].job.id, 'failed_job_4');

    const job2 = await dlq.get('failed_job_2');
    assert.ok(job2);
    assert.strictEqual(job2.error.message, 'Provider timeout on attempt 2');

    // Oldest job 1 should have been evicted
    const job1 = await dlq.get('failed_job_1');
    assert.strictEqual(job1, undefined);

    await dlq.clear();
    await dlq.close();
  });

  redisIt('should dispatch and process a background notification via BullMQ + Redis', async () => {
    const mock = new MockProvider({ name: 'fcm-redis', channel: 'push' });
    const notifier = new Notifier({
      mode: 'redis',
      redis: REDIS_URL,
      providers: [mock],
      rateLimit: { enabled: false },
      deduplication: { enabled: false },
    });

    const payload: NotificationPayload = {
      id: `bullmq_notif_${Date.now()}`,
      recipient: { id: 'u_bullmq', pushTokens: ['tok_redis'] },
      channels: ['push'],
      title: 'Distributed BullMQ Test',
      body: 'Verified end-to-end with Redis cluster queue',
    };

    const dispatchRes = await notifier.dispatch(payload);
    assert.strictEqual(dispatchRes.status, 'QUEUED');
    assert.ok(dispatchRes.jobId);

    // Wait for BullMQ worker to process job
    let delivered = false;
    for (let i = 0; i < 30; i++) {
      await new Promise((r) => setTimeout(r, 100));
      if (mock.sentPayloads.some((p) => p.id === payload.id)) {
        delivered = true;
        break;
      }
    }

    assert.ok(delivered, 'BullMQ worker should process and deliver the background job');

    await notifier.close();
  });

  const createNotifier = (providers: MockProvider[]) =>
    new Notifier({
      mode: 'redis',
      redis: REDIS_URL,
      providers,
      maxConcurrency: 20,
      rateLimit: { enabled: false },
      deadLetterQueue: new InMemoryDeadLetterQueue(),
      defaultRetryPolicy: { maxAttempts: 3, backoffMs: 20, backoffFactor: 3 },
    });
  const notification = (id: string, channels: NotificationPayload['channels']): NotificationPayload => ({
    id: `${testPrefix}${id}`,
    recipient: { id: 'u_redis' },
    channels,
    title: 'Redis',
  });

  redisIt('should release an idempotency key so that it can be used again', async () => {
    const engine = new RedisDeduplicationEngine(REDIS_URL, { keyPrefix: `${testPrefix}release:` });
    assert.strictEqual(await engine.checkAndRecord('k'), false);
    assert.strictEqual(await engine.checkAndRecord('k'), true);
    await engine.release('k');
    assert.strictEqual(await engine.checkAndRecord('k'), false);
    await engine.clear();
    await engine.close();
  });

  redisIt('should process BullMQ jobs with maxConcurrency', async () => {
    const mock = new MockProvider({ channel: 'push', delayMs: 400 });
    const notifier = createNotifier([mock]);
    let finished = 0;
    notifier.on('delivered', () => finished++);
    const start = Date.now();
    for (let i = 0; i < 10; i++) await notifier.dispatch(notification(`parallel_${i}`, ['push']));
    await waitFor(() => finished === 10);
    // One at a time would take at least 4000ms
    assert.ok(Date.now() - start < 2500, `took ${Date.now() - start}ms`);
    await notifier.close();
  });

  redisIt('should retry only the failed channel and then dead-letter it', async () => {
    const push = new MockProvider({ name: 'push', channel: 'push' });
    const email = new MockProvider({ name: 'email', channel: 'email', shouldFail: true });
    const notifier = createNotifier([push, email]);
    let delivered = 0;
    notifier.on('delivered', () => delivered++);
    await notifier.dispatch(notification('partial', ['push', 'email']));
    await waitFor(() => delivered === 1);
    await notifier.close();
    assert.strictEqual(push.sentPayloads.length, 1);
    assert.strictEqual(email.sentPayloads.length, 3);
    assert.ok(!('__deliveryState' in push.sentPayloads[0]), 'internal state must not reach providers');
  });

  redisIt('should resume a job of a crashed worker without repeating delivered channels', async () => {
    const queue = new BullMQQueueEngine(REDIS_URL);
    await queue.enqueue(notification('resume', ['push', 'email']), {
      state: { delivered: [{ success: true, channel: 'push', provider: 'push', timestamp: Date.now() }] },
    });
    await queue.close();

    const push = new MockProvider({ name: 'push', channel: 'push' });
    const email = new MockProvider({ name: 'email', channel: 'email' });
    const notifier = createNotifier([push, email]);
    await waitFor(() => email.sentPayloads.length === 1);
    await notifier.close();
    assert.strictEqual(push.sentPayloads.length, 0);
  });

  redisIt('should finish the active BullMQ job before close() resolves', async () => {
    let started = false;
    let finished = false;
    const queue = new BullMQQueueEngine(REDIS_URL);
    queue.process(async () => {
      started = true;
      await sleep(600);
      finished = true;
    });
    await queue.enqueue(notification('active', ['push']));
    await waitFor(() => started);
    await queue.close();
    assert.ok(finished);

    const client = new Redis(REDIS_URL);
    const active = await client.llen('bull:notifications-queue:active');
    client.disconnect();
    assert.strictEqual(active, 0, 'no job may stay active, it would be delivered again');
  });
});
