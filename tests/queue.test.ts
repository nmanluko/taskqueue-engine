// tests/queue.test.ts
// Integration tests for the Queue class

import { Queue } from '../src/queue/Queue';
import { Worker } from '../src/worker/Worker';

// Use ioredis-mock for tests (or a real local Redis)
const TEST_REDIS = process.env.TEST_REDIS_URL || 'redis://localhost:6379';

describe('Queue', () => {
  let queue: Queue<{ message: string }>;

  beforeEach(async () => {
    queue = new Queue({ name: `test-${Date.now()}`, redisUrl: TEST_REDIS });
  });

  afterEach(async () => {
    await queue.clear();
    await queue.close();
  });

  test('adds a job and retrieves it', async () => {
    const job = await queue.add('send-email', { message: 'hello' });
    expect(job.id).toBeDefined();
    expect(job.status).toBe('waiting');
    expect(job.data.message).toBe('hello');

    const fetched = await queue.getJob(job.id);
    expect(fetched?.id).toBe(job.id);
    expect(fetched?.name).toBe('send-email');
  });

  test('respects job priority', async () => {
    await queue.add('low', { message: 'low' }, { priority: 5 });
    await queue.add('critical', { message: 'critical' }, { priority: 1 });
    await queue.add('normal', { message: 'normal' }, { priority: 3 });

    const first = await queue.fetchNextJob();
    expect(first?.name).toBe('critical');

    const second = await queue.fetchNextJob();
    expect(second?.name).toBe('normal');
  });

  test('delays a job by specified ms', async () => {
    const job = await queue.add('delayed-job', { message: 'later' }, { delay: 5000 });
    expect(job.status).toBe('delayed');

    const metrics = await queue.getMetrics();
    expect(metrics.delayed).toBe(1);
    expect(metrics.waiting).toBe(0);
  });

  test('retries failed job with exponential backoff', async () => {
    const job = await queue.add('flaky-job', { message: 'retry me' }, { maxRetries: 3, retryDelay: 100 });
    await queue.fetchNextJob();
    await queue.markActive(job.id, 'worker-1');
    await queue.markFailed(job.id, new Error('First failure'));

    const updated = await queue.getJob(job.id);
    expect(updated?.attempts).toBe(1);
    expect(updated?.status).toBe('delayed'); // Should be delayed for retry
  });

  test('moves job to dead letter after max retries', async () => {
    const job = await queue.add('doomed-job', { message: 'dead' }, { maxRetries: 1 });

    await queue.fetchNextJob();
    await queue.markActive(job.id, 'worker-1');
    await queue.markFailed(job.id, new Error('fail 1'));

    // Manually promote delayed, fetch again
    await new Promise(r => setTimeout(r, 10));
    await queue.promoteDelayedJobs();
    await queue.fetchNextJob();
    await queue.markActive(job.id, 'worker-1');
    await queue.markFailed(job.id, new Error('fail 2'));

    const dead = await queue.getJob(job.id);
    expect(dead?.status).toBe('dead');
  });

  test('bulk job insertion', async () => {
    const jobs = await queue.addBulk([
      { name: 'job-1', data: { message: 'a' } },
      { name: 'job-2', data: { message: 'b' } },
      { name: 'job-3', data: { message: 'c' } },
    ]);
    expect(jobs).toHaveLength(3);
    const metrics = await queue.getMetrics();
    expect(metrics.waiting).toBe(3);
  });

  test('retrying a dead job re-queues it', async () => {
    const job = await queue.add('retry-dead', { message: 'dead' }, { maxRetries: 0 });
    await queue.fetchNextJob();
    await queue.markActive(job.id, 'worker-1');
    await queue.markFailed(job.id, new Error('instant death'));

    const dead = await queue.getJob(job.id);
    expect(dead?.status).toBe('dead');

    await queue.retryJob(job.id);
    const retried = await queue.getJob(job.id);
    expect(retried?.status).toBe('waiting');
    expect(retried?.attempts).toBe(0);
  });

  test('worker processes a job end to end', async () => {
    const results: string[] = [];

    const worker = new Worker(
      queue,
      async (job) => {
        results.push(job.data.message);
        return { processed: true };
      },
      { queueName: queue['name'], concurrency: 1 }
    );

    await queue.add('process-me', { message: 'hello-world' });
    worker.start();
    await new Promise(r => setTimeout(r, 1000));
    await worker.stop();

    expect(results).toContain('hello-world');
  });
});
