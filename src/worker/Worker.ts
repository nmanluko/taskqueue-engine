// src/worker/Worker.ts
// Concurrent worker that processes jobs from a queue

import { v4 as uuidv4 } from 'uuid';
import { Queue } from '../queue/Queue';
import { Job, JobHandler, WorkerConfig } from '../queue/types';
import { Logger } from '../utils/logger';

export class Worker<T = unknown> {
  private queue: Queue<T>;
  private handler: JobHandler<T>;
  private config: Required<WorkerConfig>;
  private workerId: string;
  private activeCount = 0;
  private running = false;
  private pollTimer?: NodeJS.Timeout;
  private logger: Logger;
  private activeJobs = new Map<string, NodeJS.Timeout>();

  constructor(queue: Queue<T>, handler: JobHandler<T>, config: WorkerConfig) {
    this.queue = queue;
    this.handler = handler;
    this.workerId = config.workerId || `worker-${uuidv4().slice(0, 8)}`;
    this.config = {
      queueName: config.queueName,
      concurrency: config.concurrency || 5,
      workerId: this.workerId,
      pollInterval: config.pollInterval || 500,
    };
    this.logger = new Logger(`Worker:${this.workerId}`);
  }

  // ─── Start the worker ─────────────────────────────────────────────────────
  start(): void {
    if (this.running) return;
    this.running = true;
    this.logger.info(`Worker started`, { concurrency: this.config.concurrency });
    this.poll();
  }

  // ─── Gracefully stop ──────────────────────────────────────────────────────
  async stop(): Promise<void> {
    this.running = false;
    if (this.pollTimer) clearTimeout(this.pollTimer);
    this.logger.info(`Worker stopping, waiting for ${this.activeCount} active jobs...`);

    // Wait for active jobs to finish (max 30s)
    const deadline = Date.now() + 30000;
    while (this.activeCount > 0 && Date.now() < deadline) {
      await new Promise(res => setTimeout(res, 100));
    }
    this.logger.info(`Worker stopped`);
  }

  // ─── Polling loop ─────────────────────────────────────────────────────────
  private poll(): void {
    if (!this.running) return;

    // Promote delayed jobs before each poll cycle
    this.queue.promoteDelayedJobs().catch(() => {});

    const slotsAvailable = this.config.concurrency - this.activeCount;
    const fetches = Array.from({ length: slotsAvailable }, () => this.fetchAndProcess());

    Promise.all(fetches).then((results) => {
      const didWork = results.some(Boolean);
      const delay = didWork ? 0 : this.config.pollInterval;
      this.pollTimer = setTimeout(() => this.poll(), delay);
    });
  }

  // ─── Fetch one job and process it ─────────────────────────────────────────
  private async fetchAndProcess(): Promise<boolean> {
    const job = await this.queue.fetchNextJob();
    if (!job) return false;

    this.activeCount++;
    await this.queue.markActive(job.id, this.workerId);
    this.logger.info(`Processing job`, { jobId: job.id, name: job.name });

    // Set up timeout
    const timeoutHandle = setTimeout(async () => {
      this.logger.warn(`Job timed out`, { jobId: job.id });
      await this.queue.markFailed(job.id, new Error(`Job timed out after ${job.options.timeout}ms`));
      this.activeCount--;
      this.activeJobs.delete(job.id);
    }, job.options.timeout);

    this.activeJobs.set(job.id, timeoutHandle);

    try {
      const result = await this.handler(
        job,
        (progress: number, log?: string) => this.queue.updateProgress(job.id, progress, log)
      );
      clearTimeout(timeoutHandle);
      this.activeJobs.delete(job.id);
      await this.queue.markCompleted(job.id, result);
      this.logger.info(`Job completed`, { jobId: job.id });
    } catch (err) {
      clearTimeout(timeoutHandle);
      this.activeJobs.delete(job.id);
      const error = err instanceof Error ? err : new Error(String(err));
      await this.queue.markFailed(job.id, error);
      this.logger.warn(`Job failed`, { jobId: job.id, error: error.message });
    } finally {
      this.activeCount--;
    }

    return true;
  }

  get id(): string { return this.workerId; }
  get isRunning(): boolean { return this.running; }
  get concurrentJobs(): number { return this.activeCount; }
}
