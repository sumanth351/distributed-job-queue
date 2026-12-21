import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { describe, it } from 'node:test';
import { fileURLToPath } from 'node:url';
import { SqliteJobStore } from '../src/storage/sqliteStore.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const ROOT = path.resolve(__dirname, '..');

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

describe('Multi-process worker concurrency & SIGKILL recovery', () => {
  it('processes 24 jobs across 3 separate OS worker processes with zero simultaneous duplicate claims', async () => {
    const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'djq-mp-'));
    const dbPath = path.join(tempDir, 'queue.sqlite');
    const store = new SqliteJobStore({ dbPath });
    await store.init();

    const jobIds = [];
    for (let i = 0; i < 24; i++) {
      const { job } = await store.enqueueJob({
        type: 'text_transform',
        payload: { text: `mp-item-${i}`, operation: 'uppercase', simulateDelayMs: 25 }
      });
      jobIds.push(job.id);
    }

    const workers = [1, 2, 3].map((i) =>
      spawn(process.execPath, [path.join(ROOT, 'src/worker/main.js')], {
        cwd: ROOT,
        env: {
          ...process.env,
          STORAGE_DRIVER: 'sqlite',
          SQLITE_PATH: dbPath,
          WORKER_ID: `mp-worker-${i}`,
          WORKER_CONCURRENCY: '2',
          WORKER_POLL_INTERVAL_MS: '30',
          LEASE_DURATION_MS: '5000',
          HEARTBEAT_INTERVAL_MS: '1000',
          LOG_LEVEL: 'error'
        },
        stdio: 'ignore'
      })
    );

    try {
      const deadline = Date.now() + 15_000;
      let metrics;
      while (Date.now() < deadline) {
        metrics = await store.getMetrics({ windowSeconds: 60 });
        if (metrics.countsByStatus.completed === jobIds.length) break;
        await sleep(60);
      }

      assert.equal(metrics.countsByStatus.completed, jobIds.length);
      assert.equal(metrics.countsByStatus.dead, 0);
      assert.equal(metrics.duplicates.totalExtraAttempts, 0);
      assert.equal(metrics.duplicates.leaseExpiredRecoveries, 0);

      for (const id of jobIds) {
        const job = await store.getJob(id);
        assert.equal(job.attempts, 1);
        assert.equal(job.attemptHistory.length, 1);
      }
    } finally {
      for (const w of workers) {
        if (w.exitCode === null) w.kill('SIGKILL');
      }
      await sleep(150);
      await store.close();
      fs.rmSync(tempDir, { recursive: true, force: true });
    }
  });

  it('recovers an in-flight job after SIGKILL of owning worker once lease expires', async () => {
    const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'djq-sigkill-'));
    const dbPath = path.join(tempDir, 'queue.sqlite');
    const store = new SqliteJobStore({ dbPath });
    await store.init();

    const { job } = await store.enqueueJob({
      type: 'idempotent_write',
      payload: {
        effectKey: 'sigkill-effect-1',
        value: { ok: true },
        beforeEffectMs: 0,
        afterEffectMs: 1500
      },
      maxAttempts: 3
    });

    const commonEnv = {
      ...process.env,
      STORAGE_DRIVER: 'sqlite',
      SQLITE_PATH: dbPath,
      WORKER_CONCURRENCY: '1',
      WORKER_POLL_INTERVAL_MS: '30',
      LEASE_DURATION_MS: '1200',
      HEARTBEAT_INTERVAL_MS: '400',
      LOG_LEVEL: 'error'
    };

    const worker1 = spawn(process.execPath, [path.join(ROOT, 'src/worker/main.js')], {
      cwd: ROOT,
      env: { ...commonEnv, WORKER_ID: 'kill-worker-1' },
      stdio: 'ignore'
    });

    let worker2 = null;
    try {
      // Wait for worker 1 to claim the job and persist its side effect
      const claimDeadline = Date.now() + 5000;
      while (Date.now() < claimDeadline) {
        const j = await store.getJob(job.id, { includeAttempts: false });
        if (j.status === 'running' && j.workerId === 'kill-worker-1') break;
        await sleep(30);
      }
      await sleep(200);

      worker1.kill('SIGKILL');
      await new Promise((r) => worker1.once('exit', r));

      worker2 = spawn(process.execPath, [path.join(ROOT, 'src/worker/main.js')], {
        cwd: ROOT,
        env: { ...commonEnv, WORKER_ID: 'kill-worker-2' },
        stdio: 'ignore'
      });

      const recoverDeadline = Date.now() + 10_000;
      let done;
      while (Date.now() < recoverDeadline) {
        done = await store.getJob(job.id);
        if (done.status === 'completed') break;
        await sleep(60);
      }

      assert.equal(done.status, 'completed');
      assert.equal(done.attempts, 2);
      assert.equal(done.recoveryCount, 1);
      assert.equal(done.attemptHistory[0].workerId, 'kill-worker-1');
      assert.equal(done.attemptHistory[0].outcome, 'lease_expired');
      assert.equal(done.attemptHistory[1].workerId, 'kill-worker-2');
      assert.equal(done.attemptHistory[1].recoveredFromExpiry, true);
      assert.equal(done.result.duplicateDeliveryObserved, true);
      assert.equal(done.result.invocationCount, 2);
      assert.equal(done.result.appliedByWorkerId, 'kill-worker-1');
      assert.equal(done.result.completedByWorkerId, 'kill-worker-2');
    } finally {
      for (const w of [worker1, worker2]) {
        if (w && w.exitCode === null) w.kill('SIGKILL');
      }
      await sleep(150);
      await store.close();
      fs.rmSync(tempDir, { recursive: true, force: true });
    }
  });

  it('gracefully shuts down an OS worker process via IPC shutdown message and releases timed-out work', async () => {
    const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'djq-ipc-'));
    const dbPath = path.join(tempDir, 'queue.sqlite');
    const store = new SqliteJobStore({ dbPath });
    await store.init();

    const { job } = await store.enqueueJob({
      type: 'slow_task',
      payload: { durationMs: 5000, label: 'ipc-stop', respectAbort: true },
      maxAttempts: 2
    });

    const worker = spawn(process.execPath, [path.join(ROOT, 'src/worker/main.js')], {
      cwd: ROOT,
      env: {
        ...process.env,
        STORAGE_DRIVER: 'sqlite',
        SQLITE_PATH: dbPath,
        WORKER_ID: 'ipc-worker-1',
        WORKER_CONCURRENCY: '1',
        WORKER_POLL_INTERVAL_MS: '30',
        LEASE_DURATION_MS: '5000',
        HEARTBEAT_INTERVAL_MS: '1000',
        SHUTDOWN_TIMEOUT_MS: '200',
        LOG_LEVEL: 'error'
      },
      stdio: ['ignore', 'ignore', 'ignore', 'ipc']
    });

    try {
      const claimDeadline = Date.now() + 5000;
      while (Date.now() < claimDeadline) {
        const j = await store.getJob(job.id, { includeAttempts: false });
        if (j.status === 'running' && j.workerId === 'ipc-worker-1') break;
        await sleep(30);
      }

      const exitPromise = new Promise((resolve) => worker.once('exit', (code, signal) => resolve({ code, signal })));
      worker.send({ type: 'shutdown' });
      const { code } = await exitPromise;
      assert.equal(code, 0);

      const after = await store.getJob(job.id);
      assert.equal(after.status, 'pending');
      assert.equal(after.attempts, 0);
      assert.equal(after.attemptHistory[0].outcome, 'released');

      const workers = await store.listWorkers();
      const rec = workers.find((w) => w.workerId === 'ipc-worker-1');
      assert.ok(rec);
      assert.equal(rec.status, 'stopped');
    } finally {
      if (worker.exitCode === null) worker.kill('SIGKILL');
      await sleep(150);
      await store.close();
      fs.rmSync(tempDir, { recursive: true, force: true });
    }
  });
});
