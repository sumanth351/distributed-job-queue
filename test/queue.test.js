import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { afterEach, beforeEach, describe, it } from 'node:test';
import { createLogger } from '../src/logger.js';
import { IdempotencyConflictError, InvalidStateError, LeaseLostError } from '../src/storage/errors.js';
import { SqliteJobStore } from '../src/storage/sqliteStore.js';
import { WorkerRuntime } from '../src/worker/runtime.js';

const silentLogger = createLogger({ service: 'test', level: 'silent' });

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

describe('SqliteJobStore & WorkerRuntime integration tests', () => {
  let tempDir;
  let dbPath;
  let store;

  beforeEach(async () => {
    tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'djq-unit-'));
    dbPath = path.join(tempDir, 'queue.sqlite');
    store = new SqliteJobStore({
      dbPath,
      defaultMaxAttempts: 3,
      backoffBaseMs: 200,
      backoffMaxMs: 1000,
      backoffJitterRatio: 0
    });
    await store.init();
  });

  afterEach(async () => {
    await store.close();
    fs.rmSync(tempDir, { recursive: true, force: true });
  });

  it('persists jobs across store close and reopen', async () => {
    const { job, replayed } = await store.enqueueJob({
      type: 'text_transform',
      payload: { text: 'durable world', operation: 'uppercase' },
      idempotencyKey: 'persist-1'
    });
    assert.equal(replayed, false);
    assert.equal(job.status, 'pending');

    await store.close();

    store = new SqliteJobStore({ dbPath });
    await store.init();

    const reloaded = await store.getJob(job.id);
    assert.ok(reloaded);
    assert.equal(reloaded.id, job.id);
    assert.equal(reloaded.idempotencyKey, 'persist-1');
    assert.deepEqual(reloaded.payload, { text: 'durable world', operation: 'uppercase' });
  });

  it('enforces idempotency-key replay and conflict detection (canonical JSON hash)', async () => {
    const first = await store.enqueueJob({
      type: 'text_transform',
      payload: { operation: 'uppercase', text: 'hello' },
      idempotencyKey: 'idem-abc'
    });
    assert.equal(first.replayed, false);

    // Same logical payload with different key order -> replay
    const replay = await store.enqueueJob({
      type: 'text_transform',
      payload: { text: 'hello', operation: 'uppercase' },
      idempotencyKey: 'idem-abc'
    });
    assert.equal(replay.replayed, true);
    assert.equal(replay.job.id, first.job.id);

    // Same idempotency key with different payload -> conflict
    await assert.rejects(
      () =>
        store.enqueueJob({
          type: 'text_transform',
          payload: { text: 'different', operation: 'uppercase' },
          idempotencyKey: 'idem-abc'
        }),
      (err) => err instanceof IdempotencyConflictError && err.statusCode === 409
    );
  });

  it('claims jobs atomically without simultaneous duplicate claims across workers', async () => {
    const total = 15;
    for (let i = 0; i < total; i++) {
      await store.enqueueJob({
        type: 'text_transform',
        payload: { text: `msg-${i}`, operation: 'uppercase' }
      });
    }

    const claims = await Promise.all(
      Array.from({ length: 20 }, (_, i) =>
        store.claimNextJob({
          workerId: `worker-${i}`,
          leaseDurationMs: 5000
        })
      )
    );

    const claimed = claims.filter(Boolean);
    assert.equal(claimed.length, total);

    const uniqueJobIds = new Set(claimed.map((c) => c.job.id));
    assert.equal(uniqueJobIds.size, total);
  });

  it('completes a job and retrieves deterministic result with attempt history', async () => {
    const { job } = await store.enqueueJob({
      type: 'text_transform',
      payload: { text: 'Hello Queue!', operation: 'slugify' }
    });

    const worker = new WorkerRuntime({
      store,
      workerId: 'w-complete',
      concurrency: 1,
      pollIntervalMs: 25,
      logger: silentLogger
    });
    await worker.start();

    const deadline = Date.now() + 3000;
    let current;
    while (Date.now() < deadline) {
      current = await store.getJob(job.id);
      if (current.status === 'completed') break;
      await sleep(25);
    }

    await worker.stop();

    assert.equal(current.status, 'completed');
    assert.equal(current.attempts, 1);
    assert.equal(current.result.output, 'hello-queue');
    assert.equal(current.attemptHistory.length, 1);
    assert.equal(current.attemptHistory[0].outcome, 'completed');
  });

  it('computes exponential backoff timing and respects maxAttempts', async () => {
    const t0 = 1_700_000_000_000;
    const { job } = await store.enqueueJob({
      type: 'flaky_task',
      payload: { failAttempts: 10 },
      maxAttempts: 3,
      backoffBaseMs: 200,
      backoffMaxMs: 500,
      runAtMs: t0,
      now: t0
    });

    // Attempt 1 fails -> backoff = 200ms
    const c1 = await store.claimNextJob({ workerId: 'w1', leaseDurationMs: 5000, now: t0 });
    assert.ok(c1);
    const f1 = await store.failJob({
      jobId: job.id,
      workerId: 'w1',
      leaseToken: c1.leaseToken,
      error: 'boom-1',
      jitterRatio: 0,
      now: t0 + 10
    });
    assert.equal(f1.deadLettered, false);
    assert.equal(f1.retryDelayMs, 200);
    assert.equal(f1.job.nextRunAtMs, t0 + 210);

    // Cannot be claimed before nextRunAt
    const tooEarly = await store.claimNextJob({ workerId: 'w1', leaseDurationMs: 5000, now: t0 + 209 });
    assert.equal(tooEarly, null);

    // Claim attempt 2 at t0 + 210 -> fails -> backoff = 400ms
    const c2 = await store.claimNextJob({ workerId: 'w2', leaseDurationMs: 5000, now: t0 + 210 });
    assert.ok(c2);
    assert.equal(c2.job.attempts, 2);
    const f2 = await store.failJob({
      jobId: job.id,
      workerId: 'w2',
      leaseToken: c2.leaseToken,
      error: 'boom-2',
      jitterRatio: 0,
      now: t0 + 220
    });
    assert.equal(f2.deadLettered, false);
    assert.equal(f2.retryDelayMs, 400);
    assert.equal(f2.job.nextRunAtMs, t0 + 620);

    // Attempt 3 fails -> exhausted -> moved to DLQ
    const c3 = await store.claimNextJob({ workerId: 'w1', leaseDurationMs: 5000, now: t0 + 620 });
    assert.ok(c3);
    assert.equal(c3.job.attempts, 3);
    const f3 = await store.failJob({
      jobId: job.id,
      workerId: 'w1',
      leaseToken: c3.leaseToken,
      error: 'boom-3',
      jitterRatio: 0,
      now: t0 + 630
    });
    assert.equal(f3.deadLettered, true);
    assert.equal(f3.job.status, 'dead');
    assert.equal(f3.job.dlqReason, 'max_attempts_exceeded');
    assert.ok(f3.job.deadLetteredAt);
  });

  it('supports DLQ inspection and retrying a dead job (rejecting non-dead jobs)', async () => {
    const { job } = await store.enqueueJob({
      type: 'flaky_task',
      payload: { failAttempts: 1 },
      maxAttempts: 1,
      backoffBaseMs: 50,
      backoffMaxMs: 200
    });

    const c1 = await store.claimNextJob({ workerId: 'w1', leaseDurationMs: 5000 });
    await store.failJob({ jobId: job.id, workerId: 'w1', leaseToken: c1.leaseToken, error: 'fail once' });

    const dlqBefore = await store.listDlqJobs();
    assert.equal(dlqBefore.pagination.total, 1);
    assert.equal(dlqBefore.items[0].id, job.id);

    const retried = await store.retryDlqJob(job.id, { resetAttempts: true });
    assert.equal(retried.status, 'pending');
    assert.equal(retried.attempts, 0);
    assert.equal(retried.dlqRetryCount, 1);
    assert.equal(retried.lastError, null);

    // Retrying a pending (non-dead) job must throw InvalidStateError
    await assert.rejects(
      () => store.retryDlqJob(job.id),
      (err) => err instanceof InvalidStateError && err.statusCode === 409
    );

    const dlqAfter = await store.listDlqJobs();
    assert.equal(dlqAfter.pagination.total, 0);
  });

  it('recovers jobs after lease expiry and fences stale worker completions', async () => {
    const t0 = 1_700_000_000_000;
    const { job } = await store.enqueueJob({
      type: 'idempotent_write',
      payload: { effectKey: 'charge-99', value: { amount: 99 } },
      maxAttempts: 3,
      now: t0
    });

    // Worker 1 claims with 1000ms lease
    const claim1 = await store.claimNextJob({ workerId: 'worker-crashed', leaseDurationMs: 1000, now: t0 });
    assert.ok(claim1);
    assert.equal(claim1.recovered, false);

    // Before expiry, worker 2 cannot claim it
    const tooSoon = await store.claimNextJob({ workerId: 'worker-backup', leaseDurationMs: 1000, now: t0 + 999 });
    assert.equal(tooSoon, null);

    // After expiry, worker 2 recovers it
    const claim2 = await store.claimNextJob({ workerId: 'worker-backup', leaseDurationMs: 5000, now: t0 + 1001 });
    assert.ok(claim2);
    assert.equal(claim2.recovered, true);
    assert.equal(claim2.job.id, job.id);
    assert.equal(claim2.job.attempts, 2);
    assert.equal(claim2.job.recoveryCount, 1);
    assert.notEqual(claim2.leaseToken, claim1.leaseToken);

    // Stale worker 1 waking up late MUST be fenced out
    await assert.rejects(
      () =>
        store.completeJob({
          jobId: job.id,
          workerId: 'worker-crashed',
          leaseToken: claim1.leaseToken,
          result: { stale: true },
          now: t0 + 1200
        }),
      (err) => err instanceof LeaseLostError && err.statusCode === 409
    );

    // Worker 2 finishes normally
    const done = await store.completeJob({
      jobId: job.id,
      workerId: 'worker-backup',
      leaseToken: claim2.leaseToken,
      result: { ok: true },
      now: t0 + 1300
    });
    assert.equal(done.status, 'completed');
    assert.deepEqual(done.result, { ok: true });

    const detailed = await store.getJob(job.id);
    assert.equal(detailed.attemptHistory[0].outcome, 'lease_expired');
    assert.equal(detailed.attemptHistory[1].recoveredFromExpiry, true);
    assert.equal(detailed.attemptHistory[1].outcome, 'completed');
  });

  it('deduplicates side effects safely under duplicate delivery', async () => {
    const { job } = await store.enqueueJob({
      type: 'idempotent_write',
      payload: { effectKey: 'invoice-42', value: { total: 250 } },
      maxAttempts: 3
    });

    // Simulate first delivery applying the side effect and then crashing before completeJob
    const eff1 = await store.recordIdempotentEffect({
      jobId: job.id,
      effectKey: 'invoice-42',
      effectValue: { total: 250 },
      workerId: 'worker-a',
      attempt: 1
    });
    assert.equal(eff1.applied, true);
    assert.equal(eff1.duplicate, false);
    assert.equal(eff1.invocationCount, 1);

    // Simulate duplicate delivery via WorkerRuntime
    const worker = new WorkerRuntime({
      store,
      workerId: 'worker-b',
      concurrency: 1,
      pollIntervalMs: 25,
      logger: silentLogger
    });
    await worker.start();

    const deadline = Date.now() + 3000;
    let done;
    while (Date.now() < deadline) {
      done = await store.getJob(job.id);
      if (done.status === 'completed') break;
      await sleep(25);
    }
    await worker.stop();

    assert.equal(done.status, 'completed');
    assert.equal(done.result.applied, false);
    assert.equal(done.result.duplicateDeliveryObserved, true);
    assert.equal(done.result.invocationCount, 2);
    assert.equal(done.result.appliedByWorkerId, 'worker-a');
    assert.equal(done.result.completedByWorkerId, 'worker-b');
    assert.deepEqual(done.result.storedValue, { total: 250 });
  });

  it('gracefully shuts down: stops claiming new work, finishes fast job, and releases timed-out job', async () => {
    // Test 1: Finishes fast in-flight job cleanly and leaves queued job pending
    const fast = await store.enqueueJob({
      type: 'slow_task',
      payload: { durationMs: 250, label: 'fast' }
    });
    const w1 = new WorkerRuntime({
      store,
      workerId: 'w-graceful-1',
      concurrency: 1,
      pollIntervalMs: 25,
      shutdownTimeoutMs: 2000,
      logger: silentLogger
    });
    await w1.start();
    await sleep(80);
    // Enqueue another job right as shutdown begins — worker must NOT claim it
    const queued = await store.enqueueJob({
      type: 'text_transform',
      payload: { text: 'leave me pending' }
    });
    const res1 = await w1.stop();
    assert.equal(res1.drainedCleanly, true);
    assert.equal(res1.releasedJobIds.length, 0);
    assert.equal((await store.getJob(fast.job.id)).status, 'completed');
    assert.equal((await store.getJob(queued.job.id)).status, 'pending');

    // Test 2: Releases slow job that exceeds shutdownTimeoutMs (with respectAbort: false)
    const verySlow = await store.enqueueJob({
      type: 'slow_task',
      payload: { durationMs: 4000, label: 'too-slow', respectAbort: false }
    });
    // Claim queued job first via draining or pick up verySlow specifically by clearing queued
    const cQueued = await store.claimNextJob({ workerId: 'temp', leaseDurationMs: 5000 });
    await store.completeJob({
      jobId: cQueued.job.id,
      workerId: 'temp',
      leaseToken: cQueued.leaseToken,
      result: { done: true }
    });

    const w2 = new WorkerRuntime({
      store,
      workerId: 'w-graceful-2',
      concurrency: 1,
      pollIntervalMs: 25,
      shutdownTimeoutMs: 150,
      logger: silentLogger
    });
    await w2.start();
    await sleep(80);
    const stopStarted = Date.now();
    const res2 = await w2.stop();
    const stopElapsedMs = Date.now() - stopStarted;
    assert.equal(res2.drainedCleanly, false);
    assert.deepEqual(res2.releasedJobIds, [verySlow.job.id]);
    assert.ok(stopElapsedMs < 1500, `Expected prompt shutdown release, took ${stopElapsedMs}ms`);

    const afterRelease = await store.getJob(verySlow.job.id);
    assert.equal(afterRelease.status, 'pending');
    assert.equal(afterRelease.attempts, 0); // refunded on graceful release
    assert.equal(afterRelease.attemptHistory[0].outcome, 'released');
  });

  it('releases a job claimed concurrently while graceful shutdown begins', async () => {
    const { job } = await store.enqueueJob({
      type: 'text_transform',
      payload: { text: 'race-during-stop', operation: 'uppercase' }
    });

    let releaseClaimGate;
    let enteredClaim;
    const enteredPromise = new Promise((r) => {
      enteredClaim = r;
    });
    const gatePromise = new Promise((r) => {
      releaseClaimGate = r;
    });

    const originalClaim = store.claimNextJob.bind(store);
    let intercepted = false;
    const wrappedStore = Object.create(store);
    wrappedStore.claimNextJob = async (args) => {
      const res = await originalClaim(args);
      if (res && !intercepted) {
        intercepted = true;
        enteredClaim();
        await gatePromise;
      }
      return res;
    };

    const worker = new WorkerRuntime({
      store: wrappedStore,
      workerId: 'w-claim-race',
      concurrency: 1,
      pollIntervalMs: 20,
      shutdownTimeoutMs: 500,
      logger: silentLogger
    });
    await worker.start();
    await enteredPromise;

    const stopPromise = worker.stop();
    await sleep(30);
    releaseClaimGate();
    await stopPromise;

    const after = await store.getJob(job.id);
    assert.equal(after.status, 'pending');
    assert.equal(after.attempts, 0);
    assert.equal(after.attemptHistory[0].outcome, 'released');
    assert.equal(after.attemptHistory[0].error, 'graceful_shutdown_after_claim');
  });

  it('includes lease_expired attempts in attemptFailureRate metrics', async () => {
    const t0 = 1_700_000_000_000;
    const { job } = await store.enqueueJob({
      type: 'text_transform',
      payload: { text: 'recover-me' },
      maxAttempts: 3,
      now: t0
    });
    await store.claimNextJob({ workerId: 'w-dead', leaseDurationMs: 500, now: t0 });
    const c2 = await store.claimNextJob({ workerId: 'w-live', leaseDurationMs: 5000, now: t0 + 600 });
    await store.completeJob({
      jobId: job.id,
      workerId: 'w-live',
      leaseToken: c2.leaseToken,
      result: { ok: true },
      now: t0 + 700
    });

    const metrics = await store.getMetrics({ windowSeconds: 60, now: t0 + 800 });
    assert.equal(metrics.attemptsByOutcome.lease_expired, 1);
    assert.equal(metrics.attemptsByOutcome.completed, 1);
    assert.equal(metrics.rates.attemptFailureRate.numerator, 1);
    assert.equal(metrics.rates.attemptFailureRate.denominator, 2);
    assert.equal(metrics.rates.attemptFailureRate.value, 0.5);
  });

  it('dead-letters expired leases that already exhausted max_attempts (poison-pill protection)', async () => {
    const t0 = 1_700_000_000_000;
    const { job } = await store.enqueueJob({
      type: 'slow_task',
      payload: { durationMs: 5000 },
      maxAttempts: 1,
      now: t0
    });

    await store.claimNextJob({ workerId: 'w-crash', leaseDurationMs: 500, now: t0 });
    const nextClaim = await store.claimNextJob({ workerId: 'w-next', leaseDurationMs: 500, now: t0 + 600 });
    assert.equal(nextClaim, null);

    const dead = await store.getJob(job.id);
    assert.equal(dead.status, 'dead');
    assert.equal(dead.dlqReason, 'lease_expired_max_attempts');
  });
});
