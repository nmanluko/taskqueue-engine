// src/scheduler/Scheduler.ts
// Cron-based scheduler for recurring jobs

import * as cronParser from 'cron-parser';
import Redis from 'ioredis';
import { Queue } from '../queue/Queue';
import { JobOptions } from '../queue/types';
import { Logger } from '../utils/logger';

interface ScheduledJob {
  id: string;
  name: string;
  cronExpression: string;
  jobName: string;
  data: unknown;
  options: JobOptions;
  nextRunAt: number;
  lastRunAt?: number;
  enabled: boolean;
}

export class Scheduler {
  private redis: Redis;
  private logger: Logger;
  private queues = new Map<string, Queue>();
  private running = false;
  private timer?: NodeJS.Timeout;
  private readonly SCHEDULE_KEY = 'tq:scheduler:jobs';
  private readonly TICK_INTERVAL = 10000; // Check every 10 seconds

  constructor(redis: Redis) {
    this.redis = redis;
    this.logger = new Logger('Scheduler');
  }

  // Register a queue so the scheduler can enqueue into it
  registerQueue(queue: Queue): void {
    this.queues.set(queue['name'], queue);
  }

  // Schedule a recurring job
  async schedule(
    id: string,
    cronExpression: string,
    queueName: string,
    jobName: string,
    data: unknown,
    options: JobOptions = {}
  ): Promise<ScheduledJob> {
    const interval = cronParser.parseExpression(cronExpression);
    const nextRunAt = interval.next().getTime();

    const job: ScheduledJob = {
      id,
      name: `${queueName}:${jobName}`,
      cronExpression,
      jobName,
      data,
      options,
      nextRunAt,
      enabled: true,
    };

    await this.redis.hset(this.SCHEDULE_KEY, id, JSON.stringify(job));
    this.logger.info(`Scheduled job`, { id, cron: cronExpression, next: new Date(nextRunAt).toISOString() });
    return job;
  }

  // Remove a scheduled job
  async unschedule(id: string): Promise<void> {
    await this.redis.hdel(this.SCHEDULE_KEY, id);
    this.logger.info(`Unscheduled job`, { id });
  }

  // List all scheduled jobs
  async list(): Promise<ScheduledJob[]> {
    const raw = await this.redis.hgetall(this.SCHEDULE_KEY);
    return Object.values(raw || {}).map(v => JSON.parse(v));
  }

  // Start the scheduler tick loop
  start(): void {
    if (this.running) return;
    this.running = true;
    this.logger.info('Scheduler started');
    this.tick();
  }

  stop(): void {
    this.running = false;
    if (this.timer) clearTimeout(this.timer);
    this.logger.info('Scheduler stopped');
  }

  private async tick(): Promise<void> {
    if (!this.running) return;

    try {
      const now = Date.now();
      const jobs = await this.list();

      for (const job of jobs) {
        if (!job.enabled || job.nextRunAt > now) continue;

        const queue = this.queues.get(job.name.split(':')[0]);
        if (!queue) {
          this.logger.warn(`No queue registered for scheduled job`, { jobId: job.id });
          continue;
        }

        // Enqueue the job
        await queue.add(job.jobName, job.data, job.options);
        this.logger.info(`Triggered scheduled job`, { id: job.id });

        // Compute next run time
        const interval = cronParser.parseExpression(job.cronExpression);
        const nextRunAt = interval.next().getTime();
        const updated: ScheduledJob = { ...job, lastRunAt: now, nextRunAt };
        await this.redis.hset(this.SCHEDULE_KEY, job.id, JSON.stringify(updated));
      }
    } catch (err) {
      this.logger.error('Scheduler tick error', { err });
    }

    this.timer = setTimeout(() => this.tick(), this.TICK_INTERVAL);
  }
}
