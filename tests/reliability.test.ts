import { describe, it } from 'node:test';
import assert from 'node:assert';
import { Notifier } from '../src/services/notifier.service.js';
import { MockProvider } from '../src/providers/mock.provider.js';
import { InMemoryQueueEngine } from '../src/engines/queue/in-memory-queue.js';
import { DeadLetterEntry } from '../src/engines/dead-letter-queue.js';
import { NotifierConfig } from '../src/types/config.js';
import {
  ChannelDeliveryResult,
  NotificationChannel,
  NotificationPayload,
  NotificationResult,
} from '../src/types/notification.js';

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function waitFor(condition: () => boolean, timeoutMs = 5000): Promise<void> {
  const start = Date.now();
  while (!condition()) {
    assert.ok(Date.now() - start < timeoutMs, 'Timed out waiting for condition');
    await sleep(10);
  }
}

/** Fails the first `failures` sends, then succeeds */
class FlakyProvider extends MockProvider {
  constructor(channel: NotificationChannel, private failures: number) {
    super({ name: `flaky-${channel}`, channel });
  }
  protected override async deliver(payload: NotificationPayload): Promise<ChannelDeliveryResult> {
    this.shouldFail = this.failures-- > 0;
    return super.deliver(payload);
  }
}

const mock = (channel: NotificationChannel, options: { shouldFail?: boolean; delayMs?: number } = {}) =>
  new MockProvider({ name: `mock-${channel}`, channel, ...options });

const create = (config: NotifierConfig) =>
  new Notifier({
    rateLimit: { enabled: false },
    defaultRetryPolicy: { maxAttempts: 3, backoffMs: 1 },
    ...config,
  });

const notification = (id: string, extra: Partial<NotificationPayload> = {}): NotificationPayload => ({
  id,
  recipient: { id: 'user_1' },
  channels: ['push'],
  title: 'Title',
  body: 'Body',
  ...extra,
});

function record(notifier: Notifier) {
  const events = {
    delivered: [] as NotificationResult[],
    failed: [] as NotificationResult[],
    deadLetters: [] as DeadLetterEntry[],
    suppressed: [] as string[],
  };
  notifier.on('delivered', (r) => events.delivered.push(r));
  notifier.on('failed', (r) => events.failed.push(r));
  notifier.on('dead_letter', (e) => events.deadLetters.push(e));
  notifier.on('suppressed', (e) => events.suppressed.push(e.reason));
  return events;
}

describe('Idempotency key is only kept for accepted notifications', () => {
  it('should accept a retry after the queue rejected the first dispatch', async () => {
    const push = mock('push');
    const notifier = create({ providers: [push], maxQueueSize: 1 });
    await notifier.dispatch(notification('filler'));

    const payload = notification('order', { idempotencyKey: 'order-1' });
    await assert.rejects(notifier.dispatch(payload), /capacity exceeded/);
    await waitFor(() => push.sentPayloads.length === 1);

    assert.strictEqual((await notifier.dispatch(payload)).status, 'QUEUED');
    await waitFor(() => push.sentPayloads.some((p) => p.id === 'order'));
    assert.strictEqual((await notifier.dispatch(payload)).status, 'SKIPPED_DUPLICATE');
    await notifier.close();
  });

  it('should not turn a rate limited notification into a duplicate', async () => {
    const notifier = create({
      providers: [mock('push')],
      rateLimit: { enabled: true, maxPerWindow: 1, windowSeconds: 1 },
    });
    await notifier.sendSync(notification('first'));

    const payload = notification('second', { idempotencyKey: 'second' });
    assert.strictEqual((await notifier.sendSync(payload)).status, 'RATE_LIMITED');
    await sleep(1100);
    assert.strictEqual((await notifier.sendSync(payload)).status, 'SENT');
    await notifier.close();
  });

  it('should allow sendSync() again after a total failure, but not after a partial one', async () => {
    const push = mock('push', { shouldFail: true });
    const notifier = create({ providers: [push, mock('email', { shouldFail: true })] });

    const payload = notification('sync', { idempotencyKey: 'sync', channels: ['push', 'email'] });
    assert.strictEqual((await notifier.sendSync(payload)).status, 'FAILED');
    push.shouldFail = false;
    assert.strictEqual((await notifier.sendSync(payload)).status, 'PARTIALLY_DELIVERED');
    assert.strictEqual((await notifier.sendSync(payload)).status, 'SKIPPED_DUPLICATE');
    await notifier.close();
  });
});

describe('Blocked channels', () => {
  const recipient = { id: 'user_1', preferences: { blockedChannels: ['push' as const] } };

  for (const method of ['dispatch', 'sendSync', 'schedule'] as const) {
    it(`should never use a blocked channel in ${method}()`, async () => {
      const push = mock('push');
      const email = mock('email');
      const sms = mock('sms', { shouldFail: true });
      const notifier = create({ providers: [push, email, sms] });
      const events = record(notifier);
      const send = (p: NotificationPayload) =>
        method === 'schedule' ? notifier.schedule(p, 0) : notifier[method](p);

      await send(notification('mixed', { recipient, channels: ['push', 'email'] }));
      await send(notification('only-blocked', { recipient, idempotencyKey: 'x' }));
      await send(notification('fallback', { recipient, channels: ['sms'], fallbackChannels: ['push'] }));
      await waitFor(() => events.delivered.length === 1 && events.failed.length === 1);

      assert.strictEqual(push.sentPayloads.length, 0);
      assert.deepStrictEqual(email.sentPayloads.map((p) => p.id), ['mixed']);
      assert.deepStrictEqual(events.suppressed, ['UNSUBSCRIBED']);
      await notifier.close();
    });
  }
});

describe('Queued delivery retries', () => {
  it('should retry only the failed channel and report the final result once', async () => {
    const push = mock('push');
    const email = new FlakyProvider('email', 2);
    const notifier = create({ providers: [push, email] });
    const events = record(notifier);

    await notifier.dispatch(notification('partial', { channels: ['push', 'email'] }));
    await waitFor(() => events.delivered.length === 1);

    assert.strictEqual(push.sentPayloads.length, 1);
    assert.strictEqual(email.sentPayloads.length, 3);
    assert.strictEqual(events.delivered[0].status, 'SENT');
    assert.strictEqual(await notifier.getDeadLetterQueue().count(), 0);
    await notifier.close();
    assert.strictEqual(events.delivered.length, 1);
  });

  it('should dead-letter only the undelivered channel when retries are exhausted', async () => {
    const push = mock('push');
    const email = mock('email', { shouldFail: true });
    const notifier = create({ providers: [push, email] });
    const events = record(notifier);

    await notifier.dispatch(
      notification('exhausted', { channels: ['push', 'email'], fallbackChannels: ['sms'] })
    );
    await waitFor(() => events.delivered.length === 1);

    assert.strictEqual(push.sentPayloads.length, 1);
    assert.strictEqual(email.sentPayloads.length, 3);
    assert.strictEqual(events.delivered[0].status, 'PARTIALLY_DELIVERED');
    assert.strictEqual(events.deadLetters.length, 1);
    assert.strictEqual(events.deadLetters[0].job.id, 'exhausted');
    assert.strictEqual(events.deadLetters[0].job.attemptsMade, 3);
    assert.deepStrictEqual(events.deadLetters[0].job.payload.channels, ['email']);
    await notifier.close();
  });

  it('should honour deadLetter.maxRetries and release the key after a total failure', async () => {
    const push = mock('push', { shouldFail: true });
    const notifier = create({
      providers: [push],
      defaultRetryPolicy: { backoffMs: 1 },
      deadLetter: { maxRetries: 1 },
    });
    const events = record(notifier);
    const payload = notification('total', { idempotencyKey: 'total' });

    await notifier.dispatch(payload);
    await waitFor(() => events.failed.length === 1);
    assert.strictEqual(push.sentPayloads.length, 2);
    assert.strictEqual(events.deadLetters.length, 1);

    push.shouldFail = false;
    assert.strictEqual((await notifier.dispatch(payload)).status, 'QUEUED');
    await waitFor(() => events.delivered.length === 1);
    await notifier.close();
  });

  it('should not retry the primary channel once a fallback was delivered', async () => {
    const push = mock('push', { shouldFail: true });
    const sms = mock('sms');
    const notifier = create({ providers: [push, sms] });
    const events = record(notifier);

    await notifier.dispatch(notification('fallback', { fallbackChannels: ['sms'] }));
    await notifier.close();

    assert.strictEqual(push.sentPayloads.length, 1);
    assert.strictEqual(sms.sentPayloads.length, 1);
    assert.strictEqual(events.delivered[0].isFallbackUsed, true);
    assert.strictEqual(events.deadLetters.length, 0);
  });

  it('should dead-letter the failed channel of a partial sendSync()', async () => {
    const notifier = create({ providers: [mock('push'), mock('email', { shouldFail: true })] });
    const events = record(notifier);
    await notifier.sendSync(notification('sync', { channels: ['push', 'email'] }));
    assert.deepStrictEqual(events.deadLetters.map((e) => e.job.payload.channels), [['email']]);
    await notifier.close();
  });

  it('should not send again because an event listener throws', async () => {
    const push = mock('push');
    const notifier = create({ providers: [push] });
    notifier.on('delivered', () => {
      throw new Error('listener bug');
    });
    await notifier.dispatch(notification('listener'));
    await notifier.close();
    assert.strictEqual(push.sentPayloads.length, 1);
  });
});

describe('Graceful close()', () => {
  it('should finish active, waiting and retrying jobs and still emit their events', async () => {
    const push = mock('push', { delayMs: 50 });
    const email = new FlakyProvider('email', 1);
    const notifier = create({ providers: [push, email], maxConcurrency: 1 });
    const events = record(notifier);

    for (let i = 0; i < 3; i++) await notifier.dispatch(notification(`job_${i}`));
    await notifier.dispatch(notification('retry', { channels: ['email'] }));
    await sleep(20);

    const closing = notifier.close();
    assert.strictEqual(notifier.close(), closing, 'concurrent close() calls share one shutdown');
    await assert.rejects(notifier.dispatch(notification('late')), /closed/);
    await closing;

    assert.strictEqual(push.sentPayloads.length, 3);
    assert.strictEqual(email.sentPayloads.length, 2);
    assert.strictEqual(events.delivered.length, 4);
  });

  it('should wait for a running sendSync()', async () => {
    const notifier = create({ providers: [mock('push', { delayMs: 80 })] });
    const sending = notifier.sendSync(notification('sync'));
    await sleep(10);
    await notifier.close();
    assert.strictEqual((await sending).status, 'SENT');
  });

  it('should deliver buffered digests', async () => {
    const push = mock('push');
    const notifier = create({ providers: [push], digest: { enabled: true, windowSeconds: 60 } });
    await notifier.sendSync(notification('d1', { metadata: { digestible: true } }));
    await notifier.sendSync(notification('d2', { metadata: { digestible: true } }));
    await notifier.close();
    assert.deepStrictEqual(push.sentPayloads.map((p) => p.data?.itemIds), [['d1', 'd2']]);
  });

  it('should dead-letter future in-memory jobs instead of losing them', async () => {
    const push = mock('push');
    const notifier = create({ providers: [push] });
    const events = record(notifier);
    await notifier.schedule(notification('tomorrow'), 86_400_000);
    await notifier.close();
    assert.strictEqual(push.sentPayloads.length, 0);
    assert.deepStrictEqual(events.deadLetters.map((e) => e.job.id), ['tomorrow']);
  });

  it('should give up after shutdownTimeoutMs and report unfinished jobs', async () => {
    const notifier = create({
      providers: [mock('push', { delayMs: 1500 })],
      maxConcurrency: 1,
      shutdownTimeoutMs: 100,
    });
    const events = record(notifier);
    await notifier.dispatch(notification('stuck'));
    await notifier.dispatch(notification('waiting'));
    await sleep(20);

    const start = Date.now();
    await notifier.close();
    assert.ok(Date.now() - start < 1000);
    assert.deepStrictEqual(events.deadLetters.map((e) => e.job.id).sort(), ['stuck', 'waiting']);
  });
});

describe('schedule()', () => {
  it('should render templates', async () => {
    const push = mock('push');
    const notifier = create({ providers: [push] });
    notifier.registerTemplate({ id: 'welcome', title: 'Hi {{name}}', body: 'Welcome {{name}}' });
    await notifier.schedule(
      notification('t', {
        title: undefined,
        body: undefined,
        templateId: 'welcome',
        variables: { name: 'Rakib' },
      }),
      20
    );
    await waitFor(() => push.sentPayloads.length === 1);
    assert.strictEqual(push.sentPayloads[0].title, 'Hi Rakib');
    assert.strictEqual(push.sentPayloads[0].body, 'Welcome Rakib');
    await notifier.close();
  });

  it('should validate, deduplicate and respect topic opt-outs', async () => {
    const push = mock('push');
    const notifier = create({ providers: [push] });
    const events = record(notifier);

    await assert.rejects(notifier.schedule({ id: 'bad' } as NotificationPayload, 10), /Invalid/);
    await assert.rejects(notifier.schedule(notification('nan'), new Date('nope')), /Invalid schedule/);
    await notifier.schedule(notification('a', { idempotencyKey: 'k' }), 0);
    await notifier.schedule(notification('b', { idempotencyKey: 'k' }), 0);
    await notifier.schedule(
      notification('c', {
        topic: 'marketing',
        recipient: { id: 'user_1', preferences: { topics: { marketing: false } } },
      }),
      0
    );
    await notifier.close();

    assert.deepStrictEqual(push.sentPayloads.map((p) => p.id), ['a']);
    assert.deepStrictEqual(events.suppressed, ['SKIPPED_DUPLICATE', 'UNSUBSCRIBED']);
    await assert.rejects(notifier.schedule(notification('late'), 0), /closed/);
  });

  it('should apply the rate limit when due and postpone instead of dropping', async () => {
    const push = mock('push');
    const notifier = create({
      providers: [push],
      rateLimit: { enabled: true, maxPerWindow: 1, windowSeconds: 1 },
    });
    await notifier.schedule(notification('a'), 10);
    await notifier.schedule(notification('b'), 10);
    await sleep(200);
    assert.strictEqual(push.sentPayloads.length, 1);
    await waitFor(() => push.sentPayloads.length === 2);
    await notifier.close();
  });

  it('should move a time inside quiet hours to their end', async () => {
    const notifier = create({
      providers: [mock('push')],
      quietHours: { enabled: true, startHour: 22, endHour: 7 },
    });
    let scheduledFor: Date | undefined;
    notifier.on('dispatched', (r) => (scheduledFor = r.scheduledFor));

    const at = new Date(Date.now() + 86_400_000);
    at.setUTCHours(23, 30, 0, 0);
    await notifier.schedule(notification('night'), at);
    assert.strictEqual(scheduledFor?.getUTCHours(), 7);

    at.setUTCHours(12, 30, 0, 0);
    await notifier.schedule(notification('noon'), at);
    assert.strictEqual(scheduledFor?.getTime(), at.getTime());
    await notifier.close();
  });
});

describe('payload.scheduledAt', () => {
  for (const method of ['dispatch', 'sendSync'] as const) {
    it(`should delay ${method}() until scheduledAt`, async () => {
      const push = mock('push');
      const notifier = create({ providers: [push] });
      const result = await notifier[method](
        notification('later', { scheduledAt: new Date(Date.now() + 300) })
      );
      assert.strictEqual(result.status, 'QUEUED');
      assert.strictEqual(result.jobId, 'later');
      await sleep(100);
      assert.strictEqual(push.sentPayloads.length, 0);
      await waitFor(() => push.sentPayloads.length === 1);
      await notifier.close();
    });

    it(`should send immediately in ${method}() when scheduledAt has passed`, async () => {
      const push = mock('push');
      const notifier = create({ providers: [push] });
      await notifier[method](notification('past', { scheduledAt: new Date(Date.now() - 1000) }));
      await waitFor(() => push.sentPayloads.length === 1, 200);
      await notifier.close();
    });
  }

  it('should let the explicit time of schedule() win', async () => {
    const push = mock('push');
    const notifier = create({ providers: [push] });
    await notifier.schedule(
      notification('explicit', { scheduledAt: new Date(Date.now() + 86_400_000) }),
      10
    );
    await waitFor(() => push.sentPayloads.length === 1);
    await notifier.close();
  });
});

describe('Digest', () => {
  const digestible = (id: string, extra: Partial<NotificationPayload> = {}) =>
    notification(id, { title: id, metadata: { digestible: true }, ...extra });
  const createDigest = (providers: MockProvider[]) =>
    create({ providers, digest: { enabled: true, windowSeconds: 0.2 } });

  it('should batch dispatch() and sendSync() together, but not urgent notifications', async () => {
    const push = mock('push');
    const notifier = createDigest([push]);
    assert.strictEqual((await notifier.dispatch(digestible('a'))).status, 'QUEUED');
    await notifier.sendSync(digestible('b'));
    await notifier.dispatch(digestible('urgent', { priority: 'HIGH' }));
    await waitFor(() => push.sentPayloads.length === 2);

    assert.strictEqual(push.sentPayloads[0].id, 'urgent');
    assert.strictEqual(push.sentPayloads[1].title, 'You have 2 updates');
    assert.strictEqual(push.sentPayloads[1].body, 'a\nb');
    await notifier.close();
    assert.strictEqual(push.sentPayloads.length, 2);
  });

  it('should deliver every item to the channels it asked for', async () => {
    const push = mock('push');
    const email = mock('email');
    const notifier = createDigest([push, email]);
    await notifier.dispatch(digestible('p1'));
    await notifier.dispatch(digestible('e1', { channels: ['email'] }));
    await notifier.dispatch(digestible('p2'));
    await notifier.dispatch(digestible('both1', { channels: ['push', 'email'] }));
    await notifier.dispatch(digestible('both2', { channels: ['email', 'push'] }));
    await notifier.close();

    const items = (provider: MockProvider) =>
      provider.sentPayloads.map((p) => p.data?.itemIds ?? p.id);
    assert.deepStrictEqual(items(push), [['p1', 'p2'], ['both1', 'both2']]);
    // A single item is not wrapped in a digest
    assert.deepStrictEqual(items(email), ['e1', ['both1', 'both2']]);
  });

  it('should keep fallback channels and webhook targets', async () => {
    const webhook = mock('webhook');
    const sms = mock('sms');
    const notifier = createDigest([mock('push', { shouldFail: true }), webhook, sms]);
    const hook = (id: string, webhookUrl: string) =>
      digestible(id, { channels: ['webhook'], metadata: { digestible: true, webhookUrl } });
    await notifier.dispatch(hook('x1', 'https://x.test'));
    await notifier.dispatch(hook('y1', 'https://y.test'));
    await notifier.dispatch(hook('x2', 'https://x.test'));
    await notifier.dispatch(digestible('f1', { fallbackChannels: ['sms'] }));
    await notifier.dispatch(digestible('f2', { fallbackChannels: ['sms'] }));
    await notifier.close();

    assert.deepStrictEqual(
      webhook.sentPayloads.map((p) => [p.metadata?.webhookUrl, p.data?.itemIds ?? p.id]),
      [['https://x.test', ['x1', 'x2']], ['https://y.test', 'y1']]
    );
    assert.deepStrictEqual(sms.sentPayloads.map((p) => p.data?.itemIds), [['f1', 'f2']]);
  });
});

describe('In-memory queue concurrency', () => {
  it('should run up to maxConcurrency jobs and stay idle while all slots are busy', async () => {
    const queue = new InMemoryQueueEngine(5);
    let active = 0;
    let peak = 0;
    let done = 0;
    queue.process(async () => {
      peak = Math.max(peak, ++active);
      await sleep(200);
      active--;
      done++;
    });
    for (let i = 0; i < 10; i++) await queue.enqueue(notification(`c_${i}`));
    await waitFor(() => active === 5);

    // Regression: a full queue used to spin on zero-delay timers
    const cpu = process.cpuUsage();
    await sleep(120);
    const { user, system } = process.cpuUsage(cpu);
    assert.ok((user + system) / 1000 < 60, `busy loop: ${(user + system) / 1000}ms CPU in 120ms`);

    await queue.close();
    assert.strictEqual(peak, 5);
    assert.strictEqual(done, 10);
  });
});
