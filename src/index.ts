// src/index.ts
// Main entry point — wires up queues, workers, scheduler, and API

import 'dotenv/config';
import Redis from 'ioredis';
import { Queue } from './queue/Queue';
import { Worker } from './worker/Worker';
import { Scheduler } from './scheduler/Scheduler';
import { createServer } from './api/server';
import { Logger } from './utils/logger';

const logger = new Logger('Main');
const PORT = parseInt(process.env.PORT || '3000');
const REDIS_URL = process.env.REDIS_URL || 'redis://localhost:6379';

async function main() {
  logger.info('Starting TaskQueue Engine...', { redisUrl: REDIS_URL });

  const redis = new Redis(REDIS_URL);

  // ── Define queues ──────────────────────────────────────────────────────────
  const emailQueue = new Queue({ name: 'email', redisUrl: REDIS_URL, defaultJobOptions: { maxRetries: 5 } });
  const reportQueue = new Queue({ name: 'reports', redisUrl: REDIS_URL, defaultJobOptions: { timeout: 120000 } });
  const notifyQueue = new Queue({ name: 'notifications', redisUrl: REDIS_URL });

  const queues = new Map<string, Queue>([
    ['email', emailQueue],
    ['reports', reportQueue],
    ['notifications', notifyQueue],
  ]);

  // ── Define workers with handlers ───────────────────────────────────────────
  const emailWorker = new Worker(emailQueue, async (job, updateProgress) => {
    logger.info(`Sending email`, { to: job.data });
    await updateProgress(20, 'Connecting to SMTP...');
    await new Promise(r => setTimeout(r, 300));
    await updateProgress(60, 'Sending message...');
    await new Promise(r => setTimeout(r, 400));
    await updateProgress(100, 'Email sent');
    return { sent: true, timestamp: Date.now() };
  }, { queueName: 'email', concurrency: 10 });

  const reportWorker = new Worker(reportQueue, async (job, updateProgress) => {
    logger.info(`Generating report`, { type: job.data });
    for (let i = 10; i <= 100; i += 10) {
      await updateProgress(i, `Processing step ${i / 10}/10...`);
      await new Promise(r => setTimeout(r, 200));
    }
    return { reportUrl: `/reports/${job.id}.pdf`, generatedAt: Date.now() };
  }, { queueName: 'reports', concurrency: 3 });

  const notifyWorker = new Worker(notifyQueue, async (job, updateProgress) => {
    await updateProgress(50, 'Sending push notification...');
    await new Promise(r => setTimeout(r, 150));
    await updateProgress(100);
    return { delivered: true };
  }, { queueName: 'notifications', concurrency: 20 });

  // ── Set up scheduler ───────────────────────────────────────────────────────
  const scheduler = new Scheduler(redis);
  scheduler.registerQueue(emailQueue);
  scheduler.registerQueue(reportQueue);

  // Schedule a daily report every day at 9am
  await scheduler.schedule(
    'daily-report',
    '0 9 * * *',
    'reports',
    'generate-daily-report',
    { type: 'daily', format: 'pdf' },
    { priority: 2 }
  );

  // Schedule a health-check notification every 5 minutes
  await scheduler.schedule(
    'health-check-notify',
    '*/5 * * * *',
    'notifications',
    'health-check',
    { service: 'all' }
  );

  // ── Start everything ───────────────────────────────────────────────────────
  emailWorker.start();
  reportWorker.start();
  notifyWorker.start();
  scheduler.start();

  const { httpServer } = createServer(queues, scheduler);

  httpServer.listen(PORT, () => {
    logger.info(`TaskQueue Engine running`, { port: PORT });
    logger.info(`API: http://localhost:${PORT}`);
    logger.info(`Dashboard: http://localhost:${PORT}/health`);
  });

  // ── Graceful shutdown ──────────────────────────────────────────────────────
  const shutdown = async (signal: string) => {
    logger.info(`Received ${signal}, shutting down gracefully...`);
    scheduler.stop();
    await Promise.all([
      emailWorker.stop(),
      reportWorker.stop(),
      notifyWorker.stop(),
    ]);
    await redis.quit();
    process.exit(0);
  };

  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));
}

main().catch(err => {
  logger.error('Fatal error', { err });
  process.exit(1);
});
