// src/queue/Queue.ts
// Core Queue implementation using Redis sorted sets and lists

import Redis from 'ioredis';
import { v4 as uuidv4 } from 'uuid';
import { Job, JobOptions, JobStatus, QueueConfig, QueueMetrics } from './types';
import { Logger } from '../utils/logger';

const DEFAULT_OPTIONS: Required<JobOptions> = {
  priority: 3,
  delay: 0,
  maxRetries: 3,
  retryDelay: 1000,
  timeout: 30000,
  cronExpression: '',
  removeOnComplete: false,
  removeOnFail: false,
  jobId: '',
};

export class Queue<T = unknown> {
  private redis: Redis;
  private name: string;
  private logger: Logger;
  private config: QueueConfig;

  // Redis key patterns
  private keys = {
    waiting: () => `tq:${this.name}:waiting`,       // Sorted set by priority+time
    active: () => `tq:${this.name}:active`,          // Set of active job IDs
    completed: () => `tq:${this.name}:completed`,    // Sorted set by completedAt
    failed: () => `tq:${this.name}:failed`,          // Sorted set by failedAt
    delayed: () => `tq:${this.name}:delayed`,        // Sorted set by runAt timestamp
    dead: () => `tq:${this.name}:dead`,              // Dead letter queue
    job: (id: string) => `tq:${this.name}:job:${id}`, // Job hash
    metrics: () => `tq:${this.name}:metrics`,
    throughput: () => `tq:${this.name}:throughput`,  // Time-series list
  };

  constructor(config: QueueConfig, redis?: Redis) {
    this.config = config;
    this.name = config.name;
    this.logger = new Logger(`Queue:${this.name}`);
    this.redis = redis || new Redis(config.redisUrl || process.env.REDIS_URL || 'redis://localhost:6379', {
      maxRetriesPerRequest: 3,
      lazyConnect: false,
    });

    this.redis.on('error', (err) => this.logger.error('Redis error', { err }));
    this.logger.info(`Queue "${this.name}" initialized`);
  }

  // ─── Add a job to the queue ───────────────────────────────────────────────
  async add(name: string, data: T, options: JobOptions = {}): Promise<Job<T>> {
    const opts: Required<JobOptions> = {
      ...DEFAULT_OPTIONS,
      ...this.config.defaultJobOptions,
      ...options,
      jobId: options.jobId || uuidv4(),
    };

    const now = Date.now();
    const job: Job<T> = {
      id: opts.jobId,
      name,
      queue: this.name,
      data,
      options: opts,
      status: opts.delay > 0 ? 'delayed' : 'waiting',
      priority: opts.priority,
      attempts: 0,
      maxRetries: opts.maxRetries,
      createdAt: now,
      logs: [],
    };

    const pipeline = this.redis.pipeline();

    // Store job data as a hash
    pipeline.hset(this.keys.job(job.id), {
      ...job,
      data: JSON.stringify(job.data),
      options: JSON.stringify(job.options),
      logs: JSON.stringify(job.logs),
    });

    if (opts.delay > 0) {
      // Delayed: add to sorted set with score = runAt timestamp
      const runAt = now + opts.delay;
      job.nextRunAt = runAt;
      pipeline.hset(this.keys.job(job.id), 'nextRunAt', runAt);
      pipeline.zadd(this.keys.delayed(), runAt, job.id);
    } else {
      // Immediate: score = priority (1 highest) * 1e13 + timestamp for FIFO within priority
      const score = opts.priority * 1e13 + now;
      pipeline.zadd(this.keys.waiting(), score, job.id);
    }

    await pipeline.exec();
    this.logger.info(`Job added`, { jobId: job.id, name, priority: opts.priority });
    return job;
  }

  // ─── Add multiple jobs in bulk ────────────────────────────────────────────
  async addBulk(jobs: Array<{ name: string; data: T; options?: JobOptions }>): Promise<Job<T>[]> {
    return Promise.all(jobs.map(j => this.add(j.name, j.data, j.options)));
  }

  // ─── Fetch next job for a worker (atomic using Lua script) ────────────────
  async fetchNextJob(): Promise<Job<T> | null> {
    // Lua script ensures atomic pop from sorted set
    const luaScript = `
      local key = KEYS[1]
      local now = tonumber(ARGV[1])
      local results = redis.call('ZRANGEBYSCORE', key, '-inf', '+inf', 'LIMIT', 0, 1)
      if #results == 0 then return nil end
      local jobId = results[1]
      redis.call('ZREM', key, jobId)
      return jobId
    `;

    const jobId = await this.redis.eval(luaScript, 1, this.keys.waiting(), Date.now()) as string | null;
    if (!jobId) return null;

    return this.getJob(jobId);
  }

  // ─── Mark a job as active ─────────────────────────────────────────────────
  async markActive(jobId: string, workerId: string): Promise<void> {
    const now = Date.now();
    const pipeline = this.redis.pipeline();
    pipeline.sadd(this.keys.active(), jobId);
    pipeline.hset(this.keys.job(jobId), {
      status: 'active' as JobStatus,
      processedAt: now,
      workerId,
    });
    await pipeline.exec();
  }

  // ─── Mark a job as completed ──────────────────────────────────────────────
  async markCompleted(jobId: string, result: unknown): Promise<void> {
    const now = Date.now();
    const job = await this.getJob(jobId);
    if (!job) return;

    const pipeline = this.redis.pipeline();
    pipeline.srem(this.keys.active(), jobId);
    pipeline.hset(this.keys.job(jobId), {
      status: 'completed' as JobStatus,
      completedAt: now,
      result: JSON.stringify(result),
    });

    if (!job.options.removeOnComplete) {
      pipeline.zadd(this.keys.completed(), now, jobId);
    } else {
      pipeline.del(this.keys.job(jobId));
    }

    // Track throughput
    pipeline.lpush(this.keys.throughput(), now);
    pipeline.ltrim(this.keys.throughput(), 0, 999); // Keep last 1000

    await pipeline.exec();
    this.logger.info(`Job completed`, { jobId });
  }

  // ─── Mark a job as failed, with retry logic ───────────────────────────────
  async markFailed(jobId: string, error: Error): Promise<void> {
    const now = Date.now();
    const job = await this.getJob(jobId);
    if (!job) return;

    const attempts = job.attempts + 1;
    const pipeline = this.redis.pipeline();
    pipeline.srem(this.keys.active(), jobId);
    pipeline.hset(this.keys.job(jobId), {
      attempts,
      error: error.message,
      stackTrace: error.stack || '',
    });

    if (attempts < job.maxRetries) {
      // Exponential backoff: retryDelay * 2^attempts
      const backoff = job.options.retryDelay * Math.pow(2, attempts - 1);
      const retryAt = now + backoff;
      pipeline.hset(this.keys.job(jobId), {
        status: 'delayed' as JobStatus,
        nextRunAt: retryAt,
      });
      pipeline.zadd(this.keys.delayed(), retryAt, jobId);
      this.logger.warn(`Job failed, scheduling retry ${attempts}/${job.maxRetries}`, { jobId, backoff });
    } else {
      // Move to dead letter queue
      pipeline.hset(this.keys.job(jobId), {
        status: 'dead' as JobStatus,
        failedAt: now,
      });
      pipeline.zadd(this.keys.dead(), now, jobId);
      if (job.options.removeOnFail) {
        pipeline.del(this.keys.job(jobId));
      }
      this.logger.error(`Job moved to dead letter queue`, { jobId, attempts });
    }

    await pipeline.exec();
  }

  // ─── Update job progress ──────────────────────────────────────────────────
  async updateProgress(jobId: string, progress: number, log?: string): Promise<void> {
    const pipeline = this.redis.pipeline();
    pipeline.hset(this.keys.job(jobId), 'progress', Math.min(100, Math.max(0, progress)));
    if (log) {
      const job = await this.getJob(jobId);
      const logs = [...(job?.logs || []), `[${new Date().toISOString()}] ${log}`];
      pipeline.hset(this.keys.job(jobId), 'logs', JSON.stringify(logs.slice(-50)));
    }
    await pipeline.exec();
  }

  // ─── Promote delayed jobs that are ready ──────────────────────────────────
  async promoteDelayedJobs(): Promise<number> {
    const now = Date.now();
    const readyJobIds = await this.redis.zrangebyscore(this.keys.delayed(), '-inf', now);
    if (readyJobIds.length === 0) return 0;

    const pipeline = this.redis.pipeline();
    for (const jobId of readyJobIds) {
      const job = await this.getJob(jobId);
      if (!job) continue;
      const score = job.priority * 1e13 + now;
      pipeline.zrem(this.keys.delayed(), jobId);
      pipeline.zadd(this.keys.waiting(), score, jobId);
      pipeline.hset(this.keys.job(jobId), 'status', 'waiting' as JobStatus);
    }
    await pipeline.exec();
    return readyJobIds.length;
  }

  // ─── Retry a dead job ─────────────────────────────────────────────────────
  async retryJob(jobId: string): Promise<void> {
    const now = Date.now();
    const job = await this.getJob(jobId);
    if (!job) throw new Error(`Job ${jobId} not found`);

    const score = job.priority * 1e13 + now;
    const pipeline = this.redis.pipeline();
    pipeline.zrem(this.keys.dead(), jobId);
    pipeline.zrem(this.keys.failed(), jobId);
    pipeline.hset(this.keys.job(jobId), {
      status: 'waiting' as JobStatus,
      attempts: 0,
      error: '',
      stackTrace: '',
    });
    pipeline.zadd(this.keys.waiting(), score, jobId);
    await pipeline.exec();
    this.logger.info(`Job retried manually`, { jobId });
  }

  // ─── Get a job by ID ──────────────────────────────────────────────────────
  async getJob(jobId: string): Promise<Job<T> | null> {
    const raw = await this.redis.hgetall(this.keys.job(jobId));
    if (!raw || Object.keys(raw).length === 0) return null;
    return this.deserializeJob(raw);
  }

  // ─── Get jobs by status ───────────────────────────────────────────────────
  async getJobs(status: JobStatus, start = 0, end = 49): Promise<Job<T>[]> {
    let jobIds: string[] = [];

    switch (status) {
      case 'waiting':
        jobIds = await this.redis.zrange(this.keys.waiting(), start, end);
        break;
      case 'active':
        jobIds = await this.redis.smembers(this.keys.active());
        break;
      case 'completed':
        jobIds = await this.redis.zrevrange(this.keys.completed(), start, end);
        break;
      case 'failed':
      case 'dead':
        jobIds = await this.redis.zrevrange(this.keys.dead(), start, end);
        break;
      case 'delayed':
        jobIds = await this.redis.zrange(this.keys.delayed(), start, end);
        break;
    }

    const jobs = await Promise.all(jobIds.map(id => this.getJob(id)));
    return jobs.filter(Boolean) as Job<T>[];
  }

  // ─── Queue metrics ────────────────────────────────────────────────────────
  async getMetrics(): Promise<QueueMetrics> {
    const [waiting, active, completed, dead, delayed, throughputList] = await Promise.all([
      this.redis.zcard(this.keys.waiting()),
      this.redis.scard(this.keys.active()),
      this.redis.zcard(this.keys.completed()),
      this.redis.zcard(this.keys.dead()),
      this.redis.zcard(this.keys.delayed()),
      this.redis.lrange(this.keys.throughput(), 0, -1),
    ]);

    // Calculate throughput: jobs completed in last 5 minutes
    const fiveMinAgo = Date.now() - 5 * 60 * 1000;
    const recentJobs = throughputList.filter(ts => parseInt(ts) > fiveMinAgo).length;
    const throughput = recentJobs / 5;

    const totalProcessed = completed + dead;
    const failureRate = totalProcessed > 0 ? dead / totalProcessed : 0;

    return {
      queueName: this.name,
      waiting,
      active,
      completed,
      failed: dead,
      delayed,
      dead,
      throughput,
      avgProcessingTime: 0, // Computed separately
      failureRate,
    };
  }

  // ─── Clear jobs by status ─────────────────────────────────────────────────
  async clear(status?: JobStatus): Promise<void> {
    if (!status) {
      const keys = await this.redis.keys(`tq:${this.name}:*`);
      if (keys.length > 0) await this.redis.del(...keys);
      return;
    }
    const keyMap: Record<string, string> = {
      waiting: this.keys.waiting(),
      active: this.keys.active(),
      completed: this.keys.completed(),
      dead: this.keys.dead(),
      delayed: this.keys.delayed(),
    };
    if (keyMap[status]) await this.redis.del(keyMap[status]);
  }

  async close(): Promise<void> {
    await this.redis.quit();
  }

  private deserializeJob(raw: Record<string, string>): Job<T> {
    return {
      ...raw,
      data: JSON.parse(raw.data || 'null') as T,
      options: JSON.parse(raw.options || '{}'),
      logs: JSON.parse(raw.logs || '[]'),
      createdAt: parseInt(raw.createdAt),
      processedAt: raw.processedAt ? parseInt(raw.processedAt) : undefined,
      completedAt: raw.completedAt ? parseInt(raw.completedAt) : undefined,
      failedAt: raw.failedAt ? parseInt(raw.failedAt) : undefined,
      nextRunAt: raw.nextRunAt ? parseInt(raw.nextRunAt) : undefined,
      attempts: parseInt(raw.attempts || '0'),
      maxRetries: parseInt(raw.maxRetries || '3'),
      priority: parseInt(raw.priority || '3') as Job['priority'],
      progress: raw.progress ? parseInt(raw.progress) : undefined,
      result: raw.result ? JSON.parse(raw.result) : undefined,
      status: raw.status as JobStatus,
    } as Job<T>;
  }
}
