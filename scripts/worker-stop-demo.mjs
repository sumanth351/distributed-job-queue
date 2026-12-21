/**
 * Deliberate Worker-Stop (SIGKILL) Recovery Experiment.
 *
 * Demonstrates:
 * 1. worker-a and worker-b running concurrently against the same durable SQLite store.
 * 2. Fast jobs complete before the crash.
 * 3. Slow idempotent_write jobs are claimed by worker-a (side effect applied before sleeping).
 * 4. worker-a is forcibly killed with SIGKILL mid-flight (simulating hard crash / OOM / power loss).
 * 5. After lease expiry (LEASE_DURATION_MS), worker-b automatically reclaims and completes
 *    the interrupted jobs.
 * 6. The handler_effects table records exact duplicate handler invocations vs unique applied effects.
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
    await delay(80);
  }
  throw new Error(`API did not become healthy at ${baseUrl}`);
}

async function submitJob(baseUrl, body, idempotencyKey) {
  const res = await fetch(`${baseUrl}/v1/jobs`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Idempotency-Key': idempotencyKey
    },
    body: JSON.stringify(body)
  });
  if (!res.ok) {
    throw new Error(`Submit failed (${res.status}): ${await res.text()}`);
  }
  return res.json();
}

async function run() {
  const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'djq-kill-demo-'));
  const dbPath = path.join(tempDir, 'queue.sqlite');
  const port = Number.parseInt(process.env.DEMO_API_PORT || '3102', 10);
  const baseUrl = `http://127.0.0.1:${port}`;
  const leaseDurationMs = 2000;

  const baseEnv = {
    ...process.env,
    STORAGE_DRIVER: 'sqlite',
    SQLITE_PATH: dbPath,
    API_HOST: '127.0.0.1',
    API_PORT: String(port),
    WORKER_CONCURRENCY: '2',
    WORKER_POLL_INTERVAL_MS: '50',
    LEASE_DURATION_MS: String(leaseDurationMs),
    HEARTBEAT_INTERVAL_MS: '600',
    WORKER_STALE_MS: '3500',
    BACKOFF_BASE_MS: '150',
    BACKOFF_MAX_MS: '1000',
    LOG_LEVEL: 'error'
  };

  const api = spawn(process.execPath, [path.join(ROOT, 'src/api/main.js')], {
    cwd: ROOT,
    env: baseEnv,
    stdio: 'ignore'
  });

  // Phase 1: Start ONLY worker-a so it deterministically owns the pre-stop work and the in-flight jobs.
  const workerA = spawn(process.execPath, [path.join(ROOT, 'src/worker/main.js')], {
    cwd: ROOT,
    env: { ...baseEnv, WORKER_ID: 'worker-a' },
    stdio: 'ignore'
  });

  let workerB = null;

  try {
    await waitForHealth(baseUrl);

    // Submit 4 fast jobs that complete before worker-a is killed.
    const fastIds = [];
    for (let i = 1; i <= 4; i++) {
      const r = await submitJob(
        baseUrl,
        {
          type: 'text_transform',
          payload: { text: `pre-stop job ${i}`, operation: 'uppercase' }
        },
        `pre-stop-${i}`
      );
      fastIds.push(r.jobId);
    }

    // Wait for all 4 fast jobs to complete on worker-a.
    const fastDeadline = Date.now() + 10_000;
    while (Date.now() < fastDeadline) {
      const list = await (await fetch(`${baseUrl}/v1/jobs?status=completed&limit=20`)).json();
      if (list.pagination.total === fastIds.length) break;
      await delay(60);
    }

    // Submit 2 slow idempotent_write jobs: side effect is committed immediately (beforeEffectMs: 0),
    // then the worker sleeps 1800ms before finalizing completion (afterEffectMs: 1800).
    // Killing worker-a mid-sleep proves real duplicate delivery on lease recovery!
    const crashTargetIds = [];
    for (let i = 1; i <= 2; i++) {
      const r = await submitJob(
        baseUrl,
        {
          type: 'idempotent_write',
          payload: {
            effectKey: `ledger-entry-${i}`,
            value: { entry: i, status: 'committed' },
            beforeEffectMs: 0,
            afterEffectMs: 1800
          },
          maxAttempts: 3
        },
        `crash-target-${i}`
      );
      crashTargetIds.push(r.jobId);
    }

    // Wait until worker-a has claimed BOTH crash-target jobs and started running them.
    const claimDeadline = Date.now() + 10_000;
    let runningSnapshot = null;
    while (Date.now() < claimDeadline) {
      const res = await (await fetch(`${baseUrl}/v1/jobs?status=running&limit=20`)).json();
      if (res.pagination.total === 2) {
        runningSnapshot = res.items;
        break;
      }
      await delay(40);
    }
    if (!runningSnapshot) {
      throw new Error('Timed out waiting for worker-a to claim both slow idempotent jobs');
    }

    // Give worker-a 250ms so both handlers have written their row into handler_effects before crashing.
    await delay(250);

    const beforeStopMetrics = await (await fetch(`${baseUrl}/v1/metrics?windowSeconds=60`)).json();
    const killAtIso = new Date().toISOString();
    const killAtMs = Date.now();

    // FORCIBLY KILL worker-a (hard crash, no graceful shutdown hook runs).
    workerA.kill('SIGKILL');
    await new Promise((r) => workerA.once('exit', r));

    // Also submit 2 more fast jobs while worker-a is dead.
    const postKillIds = [];
    for (let i = 1; i <= 2; i++) {
      const r = await submitJob(
        baseUrl,
        {
          type: 'text_transform',
          payload: { text: `post-kill job ${i}`, operation: 'slugify' }
        },
        `post-kill-${i}`
      );
      postKillIds.push(r.jobId);
    }

    // Start worker-b right away. It can immediately process post-kill jobs,
    // and will reclaim crash-target jobs as soon as worker-a's lease expires (~2000ms).
    workerB = spawn(process.execPath, [path.join(ROOT, 'src/worker/main.js')], {
      cwd: ROOT,
      env: { ...baseEnv, WORKER_ID: 'worker-b' },
      stdio: 'ignore'
    });

    const totalExpected = fastIds.length + crashTargetIds.length + postKillIds.length;
    const recoverDeadline = Date.now() + 15_000;
    let recoveredAtMs = null;

    while (Date.now() < recoverDeadline) {
      const m = await (await fetch(`${baseUrl}/v1/metrics?windowSeconds=60`)).json();
      if (m.countsByStatus.completed + m.countsByStatus.dead === totalExpected) {
        recoveredAtMs = Date.now();
        break;
      }
      await delay(100);
    }

    const finalMetrics = await (await fetch(`${baseUrl}/v1/metrics?windowSeconds=60`)).json();
    const crashTargetDetails = [];
    for (const id of crashTargetIds) {
      const detail = await (await fetch(`${baseUrl}/v1/jobs/${id}`)).json();
      crashTargetDetails.push({
        jobId: id,
        status: detail.job.status,
        attempts: detail.job.attempts,
        recoveryCount: detail.job.recoveryCount,
        initialWorker: detail.job.attemptHistory[0]?.workerId,
        initialOutcome: detail.job.attemptHistory[0]?.outcome,
        recoveredByWorker: detail.job.attemptHistory[1]?.workerId,
        recoveredFromExpiry: detail.job.attemptHistory[1]?.recoveredFromExpiry,
        finalOutcome: detail.job.attemptHistory[detail.job.attemptHistory.length - 1]?.outcome,
        duplicateDeliveryObserved: detail.job.result?.duplicateDeliveryObserved,
        handlerInvocationCount: detail.job.result?.invocationCount,
        effectAppliedByWorkerId: detail.job.result?.appliedByWorkerId,
        completedByWorkerId: detail.job.result?.completedByWorkerId
      });
    }

    const report = {
      experiment: 'deliberate_worker_stop_sigkill',
      leaseDurationMs,
      killedWorker: 'worker-a',
      killedAt: killAtIso,
      recoveryElapsedMs: recoveredAtMs ? recoveredAtMs - killAtMs : null,
      jobsCompletedBeforeStop: beforeStopMetrics.countsByStatus.completed,
      jobsInFlightAtKillTime: runningSnapshot.map((j) => ({
        jobId: j.id,
        type: j.type,
        workerId: j.workerId,
        attempts: j.attempts
      })),
      jobsSubmittedAfterKill: postKillIds.length,
      recoveredJobs: crashTargetDetails,
      finalCountsByStatus: finalMetrics.countsByStatus,
      duplicatesObserved: finalMetrics.duplicates,
      workers: finalMetrics.workers.items.map((w) => ({
        workerId: w.workerId,
        status: w.status,
        healthy: w.healthy,
        stale: w.stale,
        jobsCompleted: w.jobsCompleted,
        jobsFailed: w.jobsFailed
      }))
    };

    console.log(JSON.stringify(report, null, 2));
  } finally {
    for (const child of [workerA, workerB, api]) {
      if (child && child.exitCode === null) {
        child.kill('SIGKILL');
      }
    }
    await delay(150);
    fs.rmSync(tempDir, { recursive: true, force: true });
  }
}

run().catch((err) => {
  console.error('worker-stop-demo failed:', err);
  process.exit(1);
});
