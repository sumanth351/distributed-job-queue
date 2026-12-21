# Distributed Job Queue & Worker System

[![CI](https://github.com/sumanth351/distributed-job-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/sumanth351/distributed-job-queue/actions/workflows/ci.yml)
[![Live Demo](https://img.shields.io/badge/Live%20Demo-Render-10b981.svg)](https://distributed-job-queue-gqbt.onrender.com/dashboard)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE)

**Live Demo:** https://distributed-job-queue-gqbt.onrender.com/dashboard *(Health: [`/health`](https://distributed-job-queue-gqbt.onrender.com/health) · Metrics: [`/v1/metrics`](https://distributed-job-queue-gqbt.onrender.com/v1/metrics?windowSeconds=60) · Free tier may take ~30–60s to wake on first load.)*

A complete, runnable **distributed job queue and worker pool** built with Node.js (zero external runtime dependencies for the default SQLite mode), featuring:

- REST API for asynchronous job submission, status/result retrieval, filtering/pagination, DLQ inspection/retry, health checks, and metrics.
- Idempotent job submission via `Idempotency-Key` header or `idempotencyKey` field with canonical SHA-256 request hashing (`200 OK` replay on identical request, `409 Conflict` on mismatched payload).
- Durable backing store with **two pluggable adapters**:
  - **SQLite (default, runnable immediately):** uses Node's built-in `node:sqlite` (SQLite 3.52.0 in this environment) with `WAL` mode, `synchronous = FULL`, `busy_timeout`, and `BEGIN IMMEDIATE` atomic transactions.
  - **PostgreSQL (optional):** `src/storage/postgresStore.js` using `FOR UPDATE SKIP LOCKED`, with `sql/postgres_schema.sql` and `docker-compose.yml` for multi-host production deployments.
- Concurrent OS worker processes with atomic job claiming, lease heartbeats, and **fencing tokens** (`lease_token`) so stale workers cannot overwrite recovered jobs.
- Exponential backoff retries (configurable base, cap, jitter, and max attempts) and dead-letter queue (DLQ) transition + manual retry endpoint.
- Automatic crash recovery after lease/visibility timeout expiry, plus poison-pill protection (jobs whose lease expires after exhausting `maxAttempts` move directly to `dead`).
- Honest **at-least-once delivery** with a durable `handler_effects` deduplication table demonstrating idempotent side-effect handling.
- Graceful shutdown: stops claiming new work, waits up to `SHUTDOWN_TIMEOUT_MS` for in-flight jobs, and safely releases unfinished jobs back to `pending` (refunding the attempt).
- Structured JSON logging with `requestId`, `jobId`, and `workerId`, redacting sensitive keys and summarizing payload size/keys rather than logging raw payloads.

---

## Screenshots

### Desktop Overview (`/dashboard`)
Live PostgreSQL metrics, status distribution bar, job submission form with `Idempotency-Key` testing, and worker pool health cards:

![Desktop Dashboard Overview](./docs/dashboard-desktop.png)

### Dead-Letter Queue (DLQ) & Retry
Filterable DLQ view showing exhausted `flaky_task` jobs with one-click **Retry** and **Inspect** actions:

![Dead-Letter Queue View](./docs/dashboard-dlq.png)

### Job Inspector — Real `SIGKILL` Crash Recovery & Deduplication
Slide-over inspector on `job_8355bc91-e1c7-48cd-84e1-eb5e32ecb9ae` showing attempt #1 (`lease_expired` after killing `worker-6608435128de-1`), attempt #2 (`recovered` + `completed` by `worker-cabeb5cf458c-1`), distinct fencing tokens, and deduplicated `handler_effects` output (`applied: false`, `invocationCount: 2`):

![Job Inspector Showing SIGKILL Recovery](./docs/dashboard-inspector.png)

### Mobile Responsive View (`390×844`)
<p align="center">
  <img src="./docs/dashboard-mobile-overview.png" alt="Mobile Dashboard Overview" width="270" />
  &nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./docs/dashboard-mobile-dlq.png" alt="Mobile DLQ Cards View" width="270" />
</p>

---

## Architecture

```
                         ┌──────────────────────────────┐
   HTTP Clients ────────▶│  REST API (src/api/server.js)│
                         │  POST /v1/jobs               │
                         │  GET  /v1/jobs[/:id]         │
                         │  GET  /v1/dlq                │
                         │  POST /v1/dlq/:id/retry      │
                         │  GET  /v1/metrics            │
                         │  GET  /health                │
                         └──────────────┬───────────────┘
                                        │
                         ┌──────────────▼───────────────┐
                         │  Durable Job Store           │
                         │  SQLite (WAL, BEGIN IMMEDIATE│
                         │  + UPDATE ... RETURNING)     │
                         │  OR PostgreSQL               │
                         │  (FOR UPDATE SKIP LOCKED)    │
                         │                              │
                         │  Tables:                     │
                         │   - jobs                     │
                         │   - job_attempts             │
                         │   - workers                  │
                         │   - handler_effects          │
                         └──────▲───────────────▲───────┘
                                │               │
          ┌─────────────────────┴──┐         ┌──┴─────────────────────┐
          │ Worker Process 1       │         │ Worker Process N       │
          │ concurrency slots      │         │ concurrency slots      │
          │ lease heartbeat        │         │ lease heartbeat        │
          │ AbortController        │         │ AbortController        │
          │ graceful drain/release │         │ graceful drain/release │
          └────────────────────────┘         └────────────────────────┘
```

### Why SQLite is the Default Store Here

PostgreSQL (`FOR UPDATE SKIP LOCKED`) is ideal for multi-host production deployments, and both the adapter (`src/storage/postgresStore.js`), schema (`sql/postgres_schema.sql`), and `docker-compose.yml` are included. In the current development environment, neither `docker` nor `psql` is installed (and package installation is offline in the sandbox), so **SQLite via Node's built-in `node:sqlite`** is used as the default runnable durable store:

- Full ACID durability across API and worker restarts (`journal_mode = WAL`, `synchronous = FULL`).
- Safe concurrent multi-process claiming via `BEGIN IMMEDIATE` + bounded `SQLITE_BUSY` retry + `UPDATE ... RETURNING *`.
- Zero external server or package install required on Node.js >= 22.5 (verified on Node.js v25.8.2 / SQLite 3.52.0).

**Trade-off:** SQLite serializes writers to a single file on local disk, making it well-suited for single-host multi-process setups and development/testing. For multi-machine clusters, switch to `STORAGE_DRIVER=postgres` with `npm install pg` (or Docker Compose).

---

## Delivery Guarantee & Duplicate Handling

This system provides **at-least-once delivery**, **not** exactly-once execution.

Why:
- A worker can apply a side effect and then crash (`SIGKILL`, OOM, power loss, network partition) before committing `completeJob()` to the queue store.
- When the lease expires, another worker reclaims and re-executes the job.

How the system handles duplicates safely:
1. **Atomic leasing:** Two workers never hold an active claim for the same job simultaneously.
2. **Fencing tokens (`lease_token`):** Every claim generates a fresh UUID `lease_token`. `heartbeatJob`, `completeJob`, `failJob`, and `releaseJob` all require `WHERE id = ? AND status = 'running' AND worker_id = ? AND lease_token = ?`. A stalled/zombie worker waking up after losing its lease receives `LeaseLostError` and cannot corrupt the new owner's result.
3. **Idempotent handler pattern:** The built-in `idempotent_write` handler records side effects in `handler_effects` with `UNIQUE (job_id, effect_key)`. On redelivery, the handler increments `invocation_count` and returns `duplicateDeliveryObserved: true` without re-applying the effect.
4. For external side effects (payments, emails, webhooks), handlers should pass `job.id` (or an explicit `effectKey`) as an idempotency key to the downstream system.

---

## Recovery Behavior & Graceful Shutdown

- **Worker crash / stall (`SIGKILL`, freeze):** Each running job holds a lease until `lease_expires_at`. Active workers extend leases every `HEARTBEAT_INTERVAL_MS`. If a worker dies, no heartbeat arrives; once `now >= lease_expires_at`:
  - If `attempts < max_attempts`, the next `claimNextJob()` call marks the prior attempt `lease_expired`, increments `attempts` and `recovery_count`, assigns a new `lease_token`, and gives the job to a healthy worker.
  - If `attempts >= max_attempts`, the job is moved directly to `dead` with `dlqReason: "lease_expired_max_attempts"` (prevents infinite crash loops on poison-pill jobs).
- **Graceful shutdown (`SIGINT` / `SIGTERM` or `worker.stop()`):**
  1. Worker sets its status to `draining` and stops claiming new jobs.
  2. Waits up to `SHUTDOWN_TIMEOUT_MS` for in-flight jobs to complete.
  3. Any job still running after timeout is aborted (`AbortController`) and released back to `pending` with `attempts` refunded (`MAX(0, attempts - 1)`) and attempt outcome recorded as `released`.
  4. Worker marks itself `stopped` and closes its database connection.
  - *Windows note:* On Windows, `child.kill('SIGTERM')` forcefully terminates processes instead of invoking JS signal handlers. Standalone `worker.stop()`, POSIX `SIGTERM`/`SIGINT`, and cluster shutdown via `scripts/run-cluster.mjs` (which uses a Node IPC `{ type: 'shutdown' }` channel) all execute the full graceful drain.

---

## Built-in Job Handlers

| Type | Purpose | Payload |
| --- | --- | --- |
| `text_transform` | Deterministic string transforms (`uppercase`, `lowercase`, `reverse`, `slugify`, `word_count`) | `{ text, operation?, simulateDelayMs? }` |
| `flaky_task` | Simulates transient or permanent failures for retry/backoff/DLQ testing | `{ value?, failAttempts?, failRate?, workMs?, errorMessage?, permanentError? }` |
| `idempotent_write` | Records a deduplicated side effect in `handler_effects` keyed by `(jobId, effectKey)` | `{ effectKey, value?, beforeEffectMs?, afterEffectMs?, respectAbort? }` |
| `slow_task` | Sleeps for `durationMs` to test concurrency, shutdown release, and lease expiry | `{ durationMs, label?, respectAbort? }` |

---

## API Reference

All endpoints return JSON with an `X-Request-Id` header. Errors follow:

```json
{
  "error": {
    "code": "IDEMPOTENCY_CONFLICT",
    "message": "Idempotency key \"order-1\" was already used with a different request payload",
    "details": { "idempotencyKey": "order-1", "existingJobId": "job_..." }
  },
  "requestId": "req_..."
}
```

### Endpoints

| Method & Path | Description | Status Codes |
| --- | --- | --- |
| `GET /` | Service summary, active driver, dashboard link, supported handlers, endpoint list | `200` |
| `GET /dashboard` | Built-in live ops dashboard (metrics, workers, job submitter, DLQ retry, attempt inspector); `/ui` redirects here | `200`, `302` |
| `GET /health` | Checks durable store reachability (`SELECT 1`) and latency | `200`, `503` |
| `POST /v1/jobs` | Submit job (supports `Idempotency-Key` header or `idempotencyKey` body field) | `201` (new), `200` (replay), `400`, `409`, `413` |
| `GET /v1/jobs/:id` | Get job status, result/error, timestamps, and `attemptHistory` (`?includeAttempts=false` to omit) | `200`, `404` |
| `GET /v1/jobs` | List jobs with filters (`status`, `type`, `workerId`, `idempotencyKey`) and pagination (`limit`, `offset`, `sort`) | `200`, `400` |
| `GET /v1/dlq` | Inspect dead-lettered jobs (`type`, `limit`, `offset`) | `200`, `400` |
| `POST /v1/dlq/:id/retry` | Requeue a dead-lettered job (optional `{ resetAttempts, maxAttempts, delayMs }`) | `200`, `400`, `404`, `409` |
| `GET /v1/metrics` | Throughput, failure/retry rates with formulas, queue depth, duplicate counts, worker health (`?windowSeconds=60`) | `200`, `400` |

### Examples (`curl`)

```bash
# Health check
curl http://127.0.0.1:3000/health

# Submit a job with an idempotency key
curl -X POST http://127.0.0.1:3000/v1/jobs \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-key-1" \
  -d '{"type":"text_transform","payload":{"text":"Hello Queue","operation":"slugify"}}'

# Get job status, result, and attempt history
curl http://127.0.0.1:3000/v1/jobs/<JOB_ID>

# List pending/failed/completed jobs with pagination
curl "http://127.0.0.1:3000/v1/jobs?status=completed&limit=10&offset=0"

# Inspect DLQ and retry a dead job
curl http://127.0.0.1:3000/v1/dlq
curl -X POST http://127.0.0.1:3000/v1/dlq/<JOB_ID>/retry \
  -H "Content-Type: application/json" \
  -d '{"resetAttempts":true}'

# Read metrics over a 60-second window
curl "http://127.0.0.1:3000/v1/metrics?windowSeconds=60"
```

---

## Live Web Dashboard

The API includes a lightweight, zero-dependency monitoring UI (`src/api/dashboard.html`) served directly at:

- **Dashboard:** `http://127.0.0.1:3000/dashboard` (`/ui` redirects here; `GET /` continues to return JSON)

Features:
- Live DB health indicator, storage driver badge, configurable metrics window (`60s` / `5m` / `15m` / `1h`), and 2-second auto-refresh toggle.
- KPI cards (`Queue Depth`, `Completed / min`, `Failure Rate`, `Retry Rate`, `Healthy Workers`) and status distribution bar.
- Job submission form with quick presets (`Text Slugify`, `Flaky (Retry → OK)`, `Poison (→ DLQ)`, `Idempotent Write`, `Slow 6s`) and `Idempotency-Key` testing (`201 Created`, `200 Replayed`, `409 Conflict`).
- Tabbed **Jobs & DLQ** explorer with type/idempotency/sort/pagination controls and a one-click **Retry** button on dead-lettered jobs.
- Slide-over **Job Inspector** showing full metadata, payload, result, error, `leaseToken` fencing tokens, and attempt history timeline.
- Live **Workers Pool** health cards (highlights stale/crashed workers) and **Delivery & Attempts** deduplication counters.

---

## Configuration

Copy `.env.example` or set environment variables directly:

| Variable | Default | Description |
| --- | --- | --- |
| `STORAGE_DRIVER` | `sqlite` | `sqlite` (built-in) or `postgres` (requires `pg`) |
| `SQLITE_PATH` | `./data/queue.sqlite` | Path to durable SQLite file |
| `SQLITE_BUSY_TIMEOUT_MS` | `5000` | Busy lock wait timeout across OS processes |
| `DATABASE_URL` | `postgres://queue:queue@localhost:5432/jobqueue` | PostgreSQL connection URL |
| `DATABASE_SSL` | `false` | Set `true` for managed Postgres TLS with self-signed certs (e.g. Render) |
| `API_HOST` / `API_PORT` | `127.0.0.1` / `3000` | HTTP bind host & port (`API_PORT` falls back to `PORT` if set) |
| `MAX_BODY_BYTES` | `1048576` | Max JSON request size |
| `DEFAULT_MAX_ATTEMPTS` | `3` | Default attempt limit per job |
| `MAX_ALLOWED_ATTEMPTS` | `20` | Upper bound accepted by API |
| `BACKOFF_BASE_MS` | `500` | Exponential backoff base delay (`base * 2^(attempt-1)`) |
| `BACKOFF_MAX_MS` | `30000` | Maximum retry backoff delay |
| `BACKOFF_JITTER_RATIO` | `0` | Optional uniform jitter ratio (`0..1`) |
| `LEASE_DURATION_MS` | `10000` | Job visibility/lease timeout |
| `HEARTBEAT_INTERVAL_MS` | `LEASE_DURATION_MS / 3` | Lease renewal & worker heartbeat interval |
| `WORKER_ID` | `worker-<host>-<pid>` | Unique worker identifier |
| `WORKER_CONCURRENCY` | `2` | Concurrent claim slots per worker process |
| `WORKER_POLL_INTERVAL_MS` | `150` | Poll delay when queue is empty |
| `SHUTDOWN_TIMEOUT_MS` | `5000` | Max time to wait for in-flight jobs before releasing |
| `WORKER_STALE_MS` | `max(1.5 * LEASE_DURATION_MS, 15000)` | Heartbeat age after which an `active` worker is flagged `stale` |
| `WORKER_COUNT` | `3` | Number of workers launched by `npm start` |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error`, or `silent` |

---

## Setup & Run Commands

### Local (zero external dependencies, SQLite)

Prerequisites: **Node.js >= 22.5** (tested on **v25.8.2**).

```bash
cd distributed-job-queue

# Syntax check / build verification
npm run build

# Run full automated test suite (SQLite store, REST API, multi-process + SIGKILL recovery)
npm test

# Start API + 3 concurrent worker processes sharing ./data/queue.sqlite
npm start
```

Or run the API and individual workers in separate terminals:

```bash
# Terminal 1 (API)
npm run start:api

# Terminal 2 (Worker 1)
WORKER_ID=worker-1 npm run start:worker

# Terminal 3 (Worker 2)
WORKER_ID=worker-2 npm run start:worker
```

PowerShell equivalent for setting env vars:

```powershell
$env:WORKER_ID="worker-1"; npm run start:worker
```

### Reproducible Demonstrations

```bash
# Load & metrics benchmark (self-contained temp DB, API + 3 workers, 60 unique jobs + 5 replays)
npm run demo:load

# Target an already running API instead:
API_URL=http://127.0.0.1:3000 npm run demo:load

# Deliberate SIGKILL worker-stop recovery experiment
npm run demo:kill
```

### Docker Compose (PostgreSQL + API + 3 Workers)

Verified with **Docker 29.10.2** / **Docker Compose v5.8.1** (`pg` is already enabled in `Dockerfile`):

```bash
docker compose up --build -d --wait
```

This starts PostgreSQL 16 (initialized with `sql/postgres_schema.sql`), the API on `http://localhost:3000`, and 3 worker replicas configured with `STORAGE_DRIVER=postgres`.

Run the dedicated PostgreSQL integration test suite (uses an isolated temporary schema `djq_test_<hex>` and drops it on exit):

```bash
docker compose run --rm --no-deps -v "${PWD}/test:/app/test:ro" \
  -e DATABASE_URL="postgres://queue:queue_dev_password@postgres:5432/jobqueue" \
  api node --test --test-concurrency=1 test/postgres.test.js
```

Or on a host with `pg` installed and `DATABASE_URL` set:

```bash
DATABASE_URL="postgres://queue:queue_dev_password@127.0.0.1:5432/jobqueue" npm run test:postgres
```

Stop and remove the stack (plus database volume) when done:

```bash
docker compose down -v
```

### Deploy on Render (Live Public URL)

A [`render.yaml`](./render.yaml) Blueprint is included for one-click deployment with managed PostgreSQL, the REST API, the live `/dashboard` UI, and 2 concurrent OS worker processes:

[![Deploy to Render](https://render.com/images/deploy-to-render-button.svg)](https://render.com/deploy?repo=https://github.com/sumanth351/distributed-job-queue)

Or manually in the Render Dashboard: **New → Blueprint → select `sumanth351/distributed-job-queue` → Apply**.

- Once live, open `https://<your-service>.onrender.com/dashboard` (and `/health` for readiness).
- Free tier runs API + `worker-1` + `worker-2` inside one Web Service via `scripts/run-cluster.mjs` (Render Background Workers require a paid plan).
- `src/config.js` reads Render's injected `PORT` when `API_PORT` is unset; `DATABASE_SSL=true` enables TLS (`rejectUnauthorized: false`) for Render PostgreSQL.
- `PostgresJobStore.init()` uses `pg_advisory_xact_lock` so concurrent API/worker startup against a fresh empty database never hits DDL race errors.
- *Free tier caveats:* Render spins free Web Services down after 15 minutes of inactivity (~30–60s cold start), and free PostgreSQL databases expire after 30 days.

---

## Metrics Formulas

Exposed by `GET /v1/metrics?windowSeconds=60` (allowed `10..3600`):

- **Completed per minute:** `completed_jobs_in_window / (windowSeconds / 60)`
- **Failure rate (`rates.failureRate`):** `dead_jobs / (completed_jobs + dead_jobs)`
- **Attempt failure rate (`rates.attemptFailureRate`):** `(failed_attempts + lease_expired_attempts) / finalized_attempts`
- **Retry rate (`rates.retryRate`):** `jobs_with_attempts_gt_1_or_recovery / jobs_started`
- **Queue depth (`queue.depth`):** `pending + running` (also broken down into `readyNow`, `scheduledFuture`, `running`, `expiredLeasesPendingRecovery`, `completed`, `dead`, `oldestPendingAgeMs`)
- **Workers (`workers`):** counts of `total`, `active`, `draining`, `stopped`, `stale`, and `healthy` (`status === 'active'` and heartbeat age `<= WORKER_STALE_MS`).

---

## Observed Results (Measured on This Machine)

Environment: Windows, Node.js `v25.8.2`, SQLite `3.52.0` (`node:sqlite`, WAL, `synchronous=FULL`).

### Automated Tests (`npm test`)

- **20 / 20 passed** across 3 suites (`test/api.test.js`, `test/multiprocess.test.js`, `test/queue.test.js`) in `11.54 s`.
- Covers persistence across close/reopen, idempotency replay & `409` conflict, atomic concurrent claiming (in-process & 3 OS worker processes), deterministic result retrieval, exponential backoff timing, DLQ transition & retry (`200`/`404`/`409`), lease expiry recovery & fencing-token rejection of stale workers, poison-pill protection, duplicate-delivery deduplication, graceful shutdown (fast drain, prompt timeout release/refund even for non-aborting handlers, and release when a claim races with shutdown), `attemptFailureRate` including `lease_expired` attempts, API validation (including malformed URL encoding → `400`), health (`200`/`503`), IPC OS-process graceful shutdown, and real `SIGKILL` recovery.

### Load & Metrics Run (`npm run demo:load`)

Workload: 3 OS worker processes (`WORKER_CONCURRENCY=3`, `BACKOFF_BASE_MS=100`, `BACKOFF_MAX_MS=500`), submitting 60 unique jobs (40 `text_transform`, 10 `flaky_task` failing once then succeeding, 5 `flaky_task` exhausting `maxAttempts=2` into DLQ, 5 `idempotent_write`) plus 5 duplicate idempotency-key replays.

| Metric | Observed Value |
| --- | --- |
| Wall elapsed time | `0.8 s` |
| Unique jobs submitted | `60` |
| Idempotent replays (`200 OK`, `replayed: true`) | `5` |
| Final counts | `completed: 55`, `dead: 5`, `pending: 0`, `running: 0` |
| `completedPerMinute` (API 60s window) | `55` jobs/min (`55 / 1.0 min`) |
| Wall-clock burst rate (`55 / (0.8 / 60)`) | `4125` jobs/min |
| `failureRate` (`dead / (completed + dead)`) | `8.33%` (`5 / 60`) |
| `attemptFailureRate` (`(failed + lease_expired) / finalized`) | `26.67%` (`20 / 75`) |
| `retryRate` (`retried / started`) | `25%` (`15 / 60`) |
| Healthy workers | `3 / 3` (`load-worker-1`: 17 ok / 7 fail, `load-worker-2`: 21 ok / 6 fail, `load-worker-3`: 17 ok / 7 fail) |

### Deliberate Worker-Stop Experiment (`npm run demo:kill`)

Scenario: `LEASE_DURATION_MS=2000`, `WORKER_STALE_MS=3500`, `worker-a` processes 4 fast jobs, claims 2 slow `idempotent_write` jobs (side effect written immediately, then `afterEffectMs: 1800` before completion), and is killed with **`SIGKILL`** mid-flight. `worker-b` is started immediately and 2 additional fast jobs are submitted.

| Observation | Observed Value |
| --- | --- |
| Jobs completed before `SIGKILL` | `4` (all by `worker-a`) |
| Jobs in flight at kill time | `2` (`job_cb7edf28-704c-43ce-8bbb-4d4a19fcf65d`, `job_bfb68411-7a19-472a-b2b7-47eb46a8b19f`) |
| Jobs submitted after kill | `2` |
| Recovery elapsed (kill → all 8 terminal) | `3628 ms` |
| Attempt 1 outcome on both crashed jobs | `worker-a` → `lease_expired` |
| Attempt 2 outcome on both crashed jobs | `worker-b` → `completed` (`recoveredFromExpiry: true`) |
| Final counts | `completed: 8`, `dead: 0`, `pending: 0`, `running: 0` |
| Duplicate deliveries observed | `2` jobs (`totalIdempotentEffectInvocations: 4`, `uniqueIdempotentEffects: 2`, `deduplicatedDuplicateInvocations: 2`) |
| Side-effect owner vs completion owner | `effectAppliedByWorkerId: "worker-a"`, `completedByWorkerId: "worker-b"` |
| Worker health at end | `worker-b`: `healthy: true, stale: false` (4 ok / 0 fail); `worker-a`: `healthy: false, stale: true` (4 ok / 0 fail) |

### Docker Compose + PostgreSQL 16 Verification

Environment: Docker `29.10.2`, Docker Compose `v5.8.1`, `postgres:16-alpine` + `api` + 3 `worker` replicas (`STORAGE_DRIVER=postgres`, `LEASE_DURATION_MS=10000`, `WORKER_STALE_MS=15000`).

- **PostgreSQL integration tests (`test/postgres.test.js`):** **7 / 7 passed** in `2.24 s` (`2239.46 ms`), using an isolated temporary schema. Verified `ping()`, close/reopen persistence, idempotency replay/conflict + 12-way concurrent duplicate insert race (`ON CONFLICT DO NOTHING`), 24-way concurrent `FOR UPDATE SKIP LOCKED` claiming on 15 jobs, JSONB array result serialization, exponential backoff + `dead_lettered_at DESC` DLQ ordering/retry, `recoverExpiredLeases()` updating `job_attempts` + fencing stale workers, `getMetrics()` parity, and poison-pill `lease_expired_max_attempts`.
- **Live load run (`API_URL=http://127.0.0.1:3000 npm run demo:load`):** `60` unique jobs + `5` idempotent replays completed in `1.08 s` (`completed: 55`, `dead: 5`, `depth: 0`, `dlqCount: 5`), `completedPerMinute` (60 s window): `55` jobs/min, wall-clock burst rate: `3055.56` jobs/min, `failureRate`: `8.33%` (`5 / 60`), `attemptFailureRate`: `26.67%` (`20 / 75`), `retryRate`: `25%` (`15 / 60`), distributed across 3 healthy worker containers (`worker-6608435128de-1`: `17` ok / `4` fail, `worker-cabeb5cf458c-1`: `18` ok / `9` fail, `worker-f040a9f6c331-1`: `20` ok / `7` fail).
- **Real worker-container `SIGKILL` recovery (`docker kill --signal=SIGKILL 6608435128de`):** Submitted `idempotent_write` job `job_8355bc91-e1c7-48cd-84e1-eb5e32ecb9ae` (`afterEffectMs: 8000`). After killing owning container `worker-6608435128de-1` at `2026-12-21T09:33:55.837Z`, surviving worker `worker-cabeb5cf458c-1` reclaimed and completed it after lease expiry in `17578 ms` (`attempt 1: lease_expired`, `attempt 2: completed`, `recoveredFromExpiry: true`, `duplicateDeliveryObserved: true`, `invocationCount: 2`, `appliedByWorkerId: "worker-6608435128de-1"`, `completedByWorkerId: "worker-cabeb5cf458c-1"`). Health reported `driver: "postgres", reachable: true, latencyMs: 2`; during the outage `2 / 3` workers were healthy (`1` stale), and after `docker start 6608435128de` all `3 / 3` workers returned healthy.

---

## Project Layout

```
distributed-job-queue/
├── package.json
├── .env.example
├── .gitignore
├── Dockerfile
├── docker-compose.yml
├── render.yaml
├── docs/
│   └── dashboard-*.png
├── README.md
├── sql/
│   ├── sqlite_schema.sql
│   └── postgres_schema.sql
├── src/
│   ├── config.js
│   ├── logger.js
│   ├── handlers/
│   │   └── index.js
│   ├── storage/
│   │   ├── errors.js
│   │   ├── backoff.js
│   │   ├── index.js
│   │   ├── sqliteStore.js
│   │   └── postgresStore.js
│   ├── api/
│   │   ├── dashboard.html
│   │   ├── server.js
│   │   └── main.js
│   └── worker/
│       ├── runtime.js
│       └── main.js
├── scripts/
│   ├── run-cluster.mjs
│   ├── load-demo.mjs
│   └── worker-stop-demo.mjs
└── test/
    ├── queue.test.js
    ├── api.test.js
    ├── multiprocess.test.js
    └── postgres.test.js
```

## Notes

- Both storage backends are now verified live: **SQLite** (`19 / 19` tests + `demo:load` + `demo:kill` on host) and **PostgreSQL 16** (`7 / 7` tests + `demo:load` + real worker-container `SIGKILL` recovery via Docker Compose).
- On the host machine, `pg` is intentionally listed in `optionalDependencies` and installed inside the Docker image so local SQLite mode remains zero-install.

## License

This project is licensed under the [MIT License](./LICENSE).
