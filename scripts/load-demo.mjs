/**
 * Reproducible load and metrics script.
 *
 * Usage:
 *   node scripts/load-demo.mjs                 # Self-contained run (temp SQLite DB, API + 3 workers)
 *   API_URL=http://127.0.0.1:3000 node scripts/load-demo.mjs   # Target an already running API
 */
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const ROOT = path.resolve(__dirname, '..');

function delay(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function waitForHealth(baseUrl, timeoutMs = 10_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`${baseUrl}/health`);
      if (res.ok) return;
    } catch {
      // retry
    }
    await delay(100);
  }
  throw new Error(`API did not become healthy within ${timeoutMs}ms at ${baseUrl}`);
}

async function submitJob(baseUrl, body, idempotencyKey = undefined) {
  const headers = { 'Content-Type': 'application/json' };
  if (idempotencyKey) headers['Idempotency-Key'] = idempotencyKey;
  const res = await fetch(`${baseUrl}/v1/jobs`, {
    method: 'POST',
    headers,
    body: JSON.stringify(body)
  });
  const data = await res.json();
  return { status: res.status, data };
}

async function run() {
  let baseUrl = process.env.API_URL || '';
  const selfHosted = !baseUrl;
  const managedChildren = [];
  let tempDir = null;

  try {
    if (selfHosted) {
      tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'djq-load-'));
      const dbPath = path.join(tempDir, 'queue.sqlite');
      const port = Number.parseInt(process.env.LOAD_API_PORT || '3101', 10);
      baseUrl = `http://127.0.0.1:${port}`;

      const commonEnv = {
        ...process.env,
        STORAGE_DRIVER: 'sqlite',
        SQLITE_PATH: dbPath,
        API_HOST: '127.0.0.1',
        API_PORT: String(port),
        WORKER_CONCURRENCY: '3',
        WORKER_POLL_INTERVAL_MS: '50',
        BACKOFF_BASE_MS: '100',
        BACKOFF_MAX_MS: '1000',
        LEASE_DURATION_MS: '4000',
        HEARTBEAT_INTERVAL_MS: '1000',
        LOG_LEVEL: 'error'
      };

      const api = spawn(process.execPath, [path.join(ROOT, 'src/api/main.js')], {
        cwd: ROOT,
        env: commonEnv,
        stdio: 'ignore'
      });
      managedChildren.push(api);

      for (let i = 1; i <= 3; i++) {
        const w = spawn(process.execPath, [path.join(ROOT, 'src/worker/main.js')], {
          cwd: ROOT,
          env: { ...commonEnv, WORKER_ID: `load-worker-${i}` },
          stdio: 'ignore'
        });
        managedChildren.push(w);
      }

      await waitForHealth(baseUrl);
    }

    const runStart = Date.now();
    const submittedIds = [];
    let idempotentReplays = 0;

    // 1. 40 deterministic text transforms
    const textBatch = [];
    for (let i = 1; i <= 40; i++) {
      textBatch.push(
        submitJob(
          baseUrl,
          {
            type: 'text_transform',
            payload: {
              text: `Distributed Job Queue Item ${i}`,
              operation: i % 3 === 0 ? 'slugify' : i % 2 === 0 ? 'reverse' : 'uppercase',
              simulateDelayMs: 15
            }
          },
          `load-text-${i}`
        )
      );
    }
    const textResults = await Promise.all(textBatch);
    for (const r of textResults) submittedIds.push(r.data.jobId);

    // 2. Re-submit 5 of the same idempotency keys to verify dedupe
    for (let i = 1; i <= 5; i++) {
      const replay = await submitJob(
        baseUrl,
        {
          type: 'text_transform',
          payload: {
            text: `Distributed Job Queue Item ${i}`,
            operation: i % 3 === 0 ? 'slugify' : i % 2 === 0 ? 'reverse' : 'uppercase',
            simulateDelayMs: 15
          }
        },
        `load-text-${i}`
      );
      if (replay.status === 200 && replay.data.replayed) idempotentReplays++;
    }

    // 3. 10 flaky jobs that fail attempt 1 then succeed on attempt 2 (exercises retry + backoff)
    for (let i = 1; i <= 10; i++) {
      const r = await submitJob(
        baseUrl,
        {
          type: 'flaky_task',
          payload: { value: `recovered-${i}`, failAttempts: 1, workMs: 15 },
          maxAttempts: 3,
          backoffBaseMs: 100,
          backoffMaxMs: 500
        },
        `load-flaky-ok-${i}`
      );
      submittedIds.push(r.data.jobId);
    }

    // 4. 5 jobs that exhaust maxAttempts=2 and move to DLQ
    for (let i = 1; i <= 5; i++) {
      const r = await submitJob(
        baseUrl,
        {
          type: 'flaky_task',
          payload: { value: `poison-${i}`, failAttempts: 5, workMs: 10 },
          maxAttempts: 2,
          backoffBaseMs: 80,
          backoffMaxMs: 300
        },
        `load-flaky-dead-${i}`
      );
      submittedIds.push(r.data.jobId);
    }

    // 5. 5 idempotent write jobs
    for (let i = 1; i <= 5; i++) {
      const r = await submitJob(
        baseUrl,
        {
          type: 'idempotent_write',
          payload: { effectKey: `order-${i}`, value: { orderId: i, amount: i * 100 } }
        },
        `load-effect-${i}`
      );
      submittedIds.push(r.data.jobId);
    }

    // Wait until queue depth reaches 0 (all jobs terminal)
    const deadline = Date.now() + 30_000;
    let metrics = null;
    let drained = false;
    while (Date.now() < deadline) {
      metrics = await (await fetch(`${baseUrl}/v1/metrics?windowSeconds=60`)).json();
      if (metrics.queue.depth === 0 && metrics.queue.total >= submittedIds.length) {
        drained = true;
        break;
      }
      await delay(100);
    }
    if (!drained) {
      throw new Error(
        `Timed out waiting for queue to drain within 30s (remaining depth=${metrics?.queue?.depth ?? 'unknown'})`
      );
    }

    const wallElapsedSeconds = Number(((Date.now() - runStart) / 1000).toFixed(2));
    const dlq = await (await fetch(`${baseUrl}/v1/dlq?limit=20`)).json();

    const report = {
      experiment: 'load_and_metrics',
      selfHosted,
      baseUrl,
      wallElapsedSeconds,
      uniqueJobsSubmitted: submittedIds.length,
      idempotentReplaysObserved: idempotentReplays,
      ...(selfHosted ? { expectedCompleted: 55, expectedDead: 5 } : {}),
      observedThroughput: {
        windowSeconds: metrics.window.seconds,
        completedInWindow: metrics.throughput.completedInWindow,
        completedPerMinute_api60sWindow: metrics.throughput.completedPerMinute,
        completedPerMinute_wallClock: Number(
          (metrics.countsByStatus.completed / (wallElapsedSeconds / 60)).toFixed(2)
        )
      },
      rates: metrics.rates,
      queue: metrics.queue,
      countsByStatus: metrics.countsByStatus,
      attemptsByOutcome: metrics.attemptsByOutcome,
      duplicates: metrics.duplicates,
      dlqCount: dlq.pagination.total,
      workers: {
        total: metrics.workers.total,
        healthy: metrics.workers.healthy,
        active: metrics.workers.active,
        items: metrics.workers.items.map((w) => ({
          workerId: w.workerId,
          status: w.status,
          healthy: w.healthy,
          jobsCompleted: w.jobsCompleted,
          jobsFailed: w.jobsFailed
        }))
      }
    };

    console.log(JSON.stringify(report, null, 2));
  } finally {
    for (const child of managedChildren) {
      if (child.exitCode === null) {
        child.kill('SIGKILL');
      }
    }
    await delay(150);
    if (tempDir) {
      fs.rmSync(tempDir, { recursive: true, force: true });
    }
  }
}

run().catch((err) => {
  console.error('load-demo failed:', err);
  process.exit(1);
});
