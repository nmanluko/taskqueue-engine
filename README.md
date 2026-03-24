# TaskQueue Engine 🚀

A **production-grade distributed task queue engine** built from scratch in TypeScript — similar to BullMQ/Celery but implemented from the ground up to demonstrate deep understanding of distributed systems primitives.

## ✨ Features

- **Priority queues** — 5 levels (critical → low), FIFO within same priority
- **Delayed jobs** — schedule jobs to run after a specified delay
- **Retry with exponential backoff** — configurable max retries with backoff
- **Dead letter queue (DLQ)** — failed jobs after max retries move to DLQ
- **Cron scheduler** — recurring jobs via cron expressions
- **Worker concurrency** — configurable parallel job processing per worker
- **Job timeout** — auto-fail jobs that exceed a time limit
- **Progress tracking** — real-time progress updates with logs per job
- **REST API** — full CRUD for queues, jobs, scheduler
- **Real-time dashboard** — WebSocket-powered live metrics
- **Atomic operations** — Lua scripts ensure no double-processing
- **Graceful shutdown** — drains active jobs before stopping
- **Bulk job insertion** — efficient batch enqueue
- **Manual retry** — re-queue dead jobs via API

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────┐
│                  REST API / WebSocket            │
│              (Express + Socket.IO)               │
└────────────────────┬────────────────────────────┘
                     │
┌────────────────────▼────────────────────────────┐
│                  Queue Engine                    │
│   ┌──────────┐  ┌──────────┐  ┌─────────────┐   │
│   │  Queue   │  │  Worker  │  │  Scheduler  │   │
│   │(priority │  │(concurrent│  │  (cron)     │   │
│   │ sorted   │  │ polling) │  │             │   │
│   │  sets)   │  └──────────┘  └─────────────┘   │
│   └────┬─────┘                                  │
└────────┼────────────────────────────────────────┘
         │
┌────────▼────────────────────────────────────────┐
│                    Redis                         │
│  Sorted Sets (priority+delay) │ Hashes (jobs)   │
│  Sets (active) │ Lists (throughput metrics)      │
└─────────────────────────────────────────────────┘
```

### Redis Data Structures Used

| Structure | Key Pattern | Purpose |
|-----------|-------------|---------|
| Sorted Set | `tq:{queue}:waiting` | Jobs ordered by `priority * 1e13 + createdAt` |
| Sorted Set | `tq:{queue}:delayed` | Jobs ordered by `runAt` timestamp |
| Set | `tq:{queue}:active` | Currently processing job IDs |
| Sorted Set | `tq:{queue}:completed` | Completed jobs ordered by time |
| Sorted Set | `tq:{queue}:dead` | Dead-letter queue |
| Hash | `tq:{queue}:job:{id}` | All job fields |
| List | `tq:{queue}:throughput` | Completion timestamps for rate calc |
| Hash | `tq:scheduler:jobs` | All scheduled/recurring jobs |

## 🚀 Getting Started

### Prerequisites
- Node.js 20+
- Redis 7+ (or Docker)

### Installation

```bash
git clone https://github.com/YOUR_USERNAME/taskqueue-engine
cd taskqueue-engine
npm install
cp .env.example .env
```

### Start with Docker (recommended)

```bash
docker-compose up -d
# API runs on http://localhost:3000
# Redis Commander UI on http://localhost:8081
```

### Start locally

```bash
# Start Redis
docker run -d -p 6379:6379 redis:7-alpine

# Start the engine
npm run dev
```

## 📡 API Reference

### Queues

```http
GET    /health                              # Health check
GET    /queues                              # List all queues with metrics
GET    /queues/:name/metrics                # Single queue metrics
DELETE /queues/:name/jobs?status=dead       # Clear jobs by status
```

### Jobs

```http
POST   /queues/:name/jobs                  # Add a job
POST   /queues/:name/jobs/bulk             # Add jobs in bulk
GET    /queues/:name/jobs?status=waiting   # List jobs by status
GET    /queues/:name/jobs/:jobId           # Get a specific job
POST   /queues/:name/jobs/:jobId/retry     # Retry a dead job
```

#### Add a job — example

```bash
curl -X POST http://localhost:3000/queues/email/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "name": "send-welcome-email",
    "data": { "to": "user@example.com", "template": "welcome" },
    "options": {
      "priority": 2,
      "maxRetries": 5,
      "delay": 0
    }
  }'
```

#### Add a delayed job

```bash
curl -X POST http://localhost:3000/queues/notifications/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "name": "send-reminder",
    "data": { "userId": "123" },
    "options": { "delay": 3600000 }
  }'
```

### Scheduler

```http
GET    /scheduler/jobs                     # List scheduled jobs
POST   /scheduler/jobs                     # Create a cron job
DELETE /scheduler/jobs/:id                 # Remove a scheduled job
```

#### Schedule a recurring job

```bash
curl -X POST http://localhost:3000/scheduler/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "id": "weekly-report",
    "cronExpression": "0 8 * * MON",
    "queueName": "reports",
    "jobName": "generate-weekly-report",
    "data": { "format": "pdf" },
    "options": { "priority": 2 }
  }'
```

## 🧪 Running Tests

```bash
npm test
npm run test:watch
```

## 🔑 Key Design Decisions

### Why sorted sets for the queue?
Redis sorted sets give O(log N) insert + O(1) min-score extraction. We encode `priority * 1e13 + timestamp` as the score, so priority 1 (critical) jobs always appear before priority 5, with FIFO ordering within the same priority level.

### Why Lua for job fetching?
The `ZRANGEBYSCORE` + `ZREM` sequence must be atomic. Without a Lua script, two workers could race to claim the same job. The Lua script runs atomically on Redis, eliminating this race condition.

### Exponential backoff formula
`retryDelay * 2^(attempt - 1)` — a job with `retryDelay: 1000ms` retries at 1s, 2s, 4s, 8s... This prevents thundering herd on transient failures.

## 📊 Real-time Dashboard

Connect via WebSocket on the same port to receive live metrics every 2 seconds:

```javascript
const socket = io('http://localhost:3000');
socket.on('metrics', ({ metrics }) => {
  metrics.forEach(m => console.log(m.queueName, m.waiting, m.active));
});
```

## 📁 Project Structure

```
src/
├── queue/
│   ├── Queue.ts          # Core queue with Redis operations
│   └── types.ts          # TypeScript interfaces
├── worker/
│   └── Worker.ts         # Concurrent job processor
├── scheduler/
│   └── Scheduler.ts      # Cron-based recurring jobs
├── api/
│   └── server.ts         # REST API + WebSocket
├── utils/
│   └── logger.ts         # Structured logging
└── index.ts              # Entry point
tests/
└── queue.test.ts         # Integration tests
```

## 🏆 Interview Talking Points

- **Atomic job claiming** via Lua scripts (prevents double-processing)
- **Priority + FIFO** encoding in a single sorted set score
- **Exponential backoff** prevents retry storms
- **Dead letter queues** for observability into permanently failed jobs
- **Worker concurrency** with graceful shutdown
- **WebSocket** for real-time push instead of polling

## License

MIT
