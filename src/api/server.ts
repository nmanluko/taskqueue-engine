// src/api/server.ts
// Express REST API for managing queues and jobs

import express, { Request, Response, NextFunction } from 'express';
import cors from 'cors';
import rateLimit from 'express-rate-limit';
import { Server as HttpServer } from 'http';
import { Server as SocketIOServer } from 'socket.io';
import { Queue } from '../queue/Queue';
import { Scheduler } from '../scheduler/Scheduler';
import { JobStatus } from '../queue/types';
import { Logger } from '../utils/logger';

const logger = new Logger('API');

export function createServer(queues: Map<string, Queue>, scheduler: Scheduler) {
  const app = express();
  const httpServer = new HttpServer(app);
  const io = new SocketIOServer(httpServer, {
    cors: { origin: '*' },
  });

  app.use(cors());
  app.use(express.json());
  app.use(rateLimit({ windowMs: 60_000, max: 300 }));

  // ── Health ────────────────────────────────────────────────────────────────
  app.get('/health', (_req, res) => {
    res.json({ status: 'ok', timestamp: new Date().toISOString(), queues: [...queues.keys()] });
  });

  // ── Queue listing ─────────────────────────────────────────────────────────
  app.get('/queues', async (_req, res) => {
    const metrics = await Promise.all([...queues.values()].map(q => q.getMetrics()));
    res.json({ queues: metrics });
  });

  // ── Add a job ─────────────────────────────────────────────────────────────
  app.post('/queues/:queueName/jobs', async (req: Request, res: Response) => {
    const queue = queues.get(req.params.queueName);
    if (!queue) return res.status(404).json({ error: `Queue "${req.params.queueName}" not found` });

    const { name, data, options } = req.body;
    if (!name) return res.status(400).json({ error: 'Job "name" is required' });

    const job = await queue.add(name, data, options || {});
    res.status(201).json({ job });
  });

  // ── Add bulk jobs ─────────────────────────────────────────────────────────
  app.post('/queues/:queueName/jobs/bulk', async (req: Request, res: Response) => {
    const queue = queues.get(req.params.queueName);
    if (!queue) return res.status(404).json({ error: 'Queue not found' });

    const { jobs } = req.body;
    if (!Array.isArray(jobs)) return res.status(400).json({ error: '"jobs" must be an array' });

    const created = await queue.addBulk(jobs);
    res.status(201).json({ jobs: created, count: created.length });
  });

  // ── Get jobs by status ────────────────────────────────────────────────────
  app.get('/queues/:queueName/jobs', async (req: Request, res: Response) => {
    const queue = queues.get(req.params.queueName);
    if (!queue) return res.status(404).json({ error: 'Queue not found' });

    const status = (req.query.status as JobStatus) || 'waiting';
    const start = parseInt(req.query.start as string) || 0;
    const end = parseInt(req.query.end as string) || 49;
    const jobs = await queue.getJobs(status, start, end);
    res.json({ jobs, count: jobs.length });
  });

  // ── Get single job ────────────────────────────────────────────────────────
  app.get('/queues/:queueName/jobs/:jobId', async (req: Request, res: Response) => {
    const queue = queues.get(req.params.queueName);
    if (!queue) return res.status(404).json({ error: 'Queue not found' });

    const job = await queue.getJob(req.params.jobId);
    if (!job) return res.status(404).json({ error: 'Job not found' });
    res.json({ job });
  });

  // ── Retry a dead job ──────────────────────────────────────────────────────
  app.post('/queues/:queueName/jobs/:jobId/retry', async (req: Request, res: Response) => {
    const queue = queues.get(req.params.queueName);
    if (!queue) return res.status(404).json({ error: 'Queue not found' });

    await queue.retryJob(req.params.jobId);
    res.json({ message: 'Job re-queued for retry' });
  });

  // ── Queue metrics ─────────────────────────────────────────────────────────
  app.get('/queues/:queueName/metrics', async (req: Request, res: Response) => {
    const queue = queues.get(req.params.queueName);
    if (!queue) return res.status(404).json({ error: 'Queue not found' });

    const metrics = await queue.getMetrics();
    res.json({ metrics });
  });

  // ── Clear a queue ─────────────────────────────────────────────────────────
  app.delete('/queues/:queueName/jobs', async (req: Request, res: Response) => {
    const queue = queues.get(req.params.queueName);
    if (!queue) return res.status(404).json({ error: 'Queue not found' });

    const status = req.query.status as JobStatus | undefined;
    await queue.clear(status);
    res.json({ message: 'Jobs cleared' });
  });

  // ── Scheduler endpoints ───────────────────────────────────────────────────
  app.get('/scheduler/jobs', async (_req, res) => {
    const jobs = await scheduler.list();
    res.json({ jobs });
  });

  app.post('/scheduler/jobs', async (req: Request, res: Response) => {
    const { id, cronExpression, queueName, jobName, data, options } = req.body;
    if (!id || !cronExpression || !queueName || !jobName) {
      return res.status(400).json({ error: 'id, cronExpression, queueName, jobName are required' });
    }
    const job = await scheduler.schedule(id, cronExpression, queueName, jobName, data, options);
    res.status(201).json({ job });
  });

  app.delete('/scheduler/jobs/:id', async (req: Request, res: Response) => {
    await scheduler.unschedule(req.params.id);
    res.json({ message: 'Scheduled job removed' });
  });

  // ── Error handler ─────────────────────────────────────────────────────────
  app.use((err: Error, _req: Request, res: Response, _next: NextFunction) => {
    logger.error('Unhandled error', { err });
    res.status(500).json({ error: 'Internal server error' });
  });

  // ── WebSocket: push real-time metrics ─────────────────────────────────────
  io.on('connection', (socket) => {
    logger.info('Dashboard client connected', { id: socket.id });
    const interval = setInterval(async () => {
      const metrics = await Promise.all([...queues.values()].map(q => q.getMetrics()));
      socket.emit('metrics', { metrics, timestamp: Date.now() });
    }, 2000);
    socket.on('disconnect', () => clearInterval(interval));
  });

  return { app, httpServer, io };
}
