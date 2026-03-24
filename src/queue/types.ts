// src/queue/types.ts
// Core types for the distributed task queue engine

export type JobStatus =
  | 'waiting'
  | 'active'
  | 'completed'
  | 'failed'
  | 'delayed'
  | 'dead';

export type JobPriority = 1 | 2 | 3 | 4 | 5; // 1 = critical, 5 = low

export interface JobOptions {
  priority?: JobPriority;       // Default: 3
  delay?: number;               // Milliseconds to delay execution
  maxRetries?: number;          // Default: 3
  retryDelay?: number;          // Base delay between retries (ms), uses exponential backoff
  timeout?: number;             // Job timeout in ms (default: 30000)
  cronExpression?: string;      // For recurring jobs
  removeOnComplete?: boolean;   // Auto-remove on success (default: false)
  removeOnFail?: boolean;       // Auto-remove on failure (default: false)
  jobId?: string;               // Custom job ID (auto-generated if omitted)
}

export interface Job<T = unknown> {
  id: string;
  name: string;
  queue: string;
  data: T;
  options: Required<JobOptions>;
  status: JobStatus;
  priority: JobPriority;
  attempts: number;
  maxRetries: number;
  createdAt: number;       // Unix timestamp ms
  processedAt?: number;
  completedAt?: number;
  failedAt?: number;
  nextRunAt?: number;      // For scheduled/recurring jobs
  result?: unknown;
  error?: string;
  stackTrace?: string;
  workerId?: string;
  progress?: number;       // 0-100
  logs: string[];
}

export interface QueueMetrics {
  queueName: string;
  waiting: number;
  active: number;
  completed: number;
  failed: number;
  delayed: number;
  dead: number;
  throughput: number;      // jobs/minute (last 5 min)
  avgProcessingTime: number; // ms
  failureRate: number;     // 0-1
}

export interface WorkerConfig {
  queueName: string;
  concurrency: number;     // Max parallel jobs this worker handles
  workerId?: string;
  pollInterval?: number;   // ms between polls when idle
}

export type JobHandler<T = unknown> = (
  job: Job<T>,
  updateProgress: (progress: number, log?: string) => Promise<void>
) => Promise<unknown>;

export interface QueueConfig {
  name: string;
  redisUrl?: string;
  defaultJobOptions?: Partial<JobOptions>;
  maxConcurrency?: number;
}
