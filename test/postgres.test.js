import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import { after, before, beforeEach, describe, it } from 'node:test';
import { createLogger } from '../src/logger.js';
import { IdempotencyConflictError, InvalidStateError, LeaseLostError } from '../src/storage/errors.js';
import { PostgresJobStore } from '../src/storage/postgresStore.js';
import { WorkerRuntime } from '../src/worker/runtime.js';

const BASE_DATABASE_URL = process.env.DATABASE_URL || '';
const silentLogger = createLogger({ service: 'pg-test', level: 'silent' });

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

function withSearchPath(rawUrl, schemaName) {
  const url = new URL(rawUrl);
  url.searchParams.set('options', `-c search_path=${schemaName}`);
  return url.toString();
}

describe(
  'PostgresJobStore integration tests',
  { skip: !BASE_DATABASE_URL ? 'DATABASE_URL not set; skipping PostgreSQL integration tests' : false },
  () => {
    const schemaName = `djq_test_${crypto.randomBytes(6).toString('hex')}`;
    const testDatabaseUrl = BASE_DATABASE_URL ? withSearchPath(BASE_DATABASE_URL, schemaName) : '';
    let adminClient;
    let store;

    before(async () => {
      const pg = await import('pg');
      const Client = pg.default?.Client || pg.Client;
      adminClient = new Client({ connectionString: BASE_DATABASE_URL });
      await adminClient.connect();
      await adminClient.query(`CREATE SCHEMA "${schemaName}"`);

      store = new PostgresJobStore({
        connectionString: testDatabaseUrl,
        defaultMaxAttempts: 3,
        backoffBaseMs: 200,
        backoffMaxMs: 1000,
        backoffJitterRatio: 0
      });
      await store.init();
    });

    beforeEach(async () => {
      await store.pool.query(
        `TRUNCATE TABLE "${schemaName}".handler_effects, "${schemaName}".job_attempts, "${schemaName}".jobs, "${schemaName}".workers RESTART IDENTITY CASCADE`
      );
    });

    after(async () => {
      if (store) {
        await store.close();
      }
      if (adminClient) {
        await adminClient.query(`DROP SCHEMA IF EXISTS "${schemaName}" CASCADE`);
        await adminClient.end();
      }
    });

    it('reports ping reachability and persists jobs across close and reopen', async () => {
      const ping = await store.ping();
      assert.equal(ping.driver, 'postgres');
      assert.equal(ping.reachable, true);

      const { job, replayed } = await store.enqueueJob({
        type: 'text_transform',
        payload: { text: 'durable pg world', operation: 'uppercase' },
        idempotencyKey: 'pg-persist-1'
      });
      assert.equal(replayed, false);

      await store.close();
      await assert.rejects(() => store.ping());

      store = new PostgresJobStore({
        connectionString: testDatabaseUrl,
        defaultMaxAttempts: 3,
        backoffBaseMs: 200,
        backoffMaxMs: 1000,
        backoffJitterRatio: 0
      });
      await store.init();

      const reloaded = await store.getJob(job.id);
      assert.ok(reloaded);
      assert.equal(reloaded.idempotencyKey, 'pg-persist-1');
      assert.deepEqual(reloaded.payload, { text: 'durable pg world', operation: 'uppercase' });
    });

    it('handles idempotency replay, conflict detection, and concurrent duplicate submissions safely', async () => {
      const first = await store.enqueueJob({
        type: 'text_transform',
        payload: { operation: 'uppercase', text: 'hello' },
        idempotencyKey: 'pg-idem-abc'
      });
      assert.equal(first.replayed, false);

      const replay = await store.enqueueJob({
        type: 'text_transform',
        payload: { text: 'hello', operation: 'uppercase' },
        idempotencyKey: 'pg-idem-abc'
      });
      assert.equal(replay.replayed, true);
      assert.equal(replay.job.id, first.job.id);

      await assert.rejects(
        () =>
          store.enqueueJob({
            type: 'text_transform',
            payload: { text: 'different', operation: 'uppercase' },
            idempotencyKey: 'pg-idem-abc'
          }),
        (err) => err instanceof IdempotencyConflictError && err.statusCode === 409
      );

      // Concurrent race on the same new idempotency key (exercises ON CONFLICT DO NOTHING path)
      const race = await Promise.all(
        Array.from({ length: 12 }, () =>
          store.enqueueJob({
            type: 'text_transform',
            payload: { text: 'race-payload', operation: 'slugify' },
            idempotencyKey: 'pg-idem-race'
          })
        )
      );
      const uniqueIds = new Set(race.map((r) => r.job.id));
      assert.equal(uniqueIds.size, 1);
      assert.equal(race.filter((r) => !r.replayed).length, 1);
      assert.equal(race.filter((r) => r.replayed).length, 11);
    });

    it('claims jobs atomically with FOR UPDATE SKIP LOCKED without duplicate claims', async () => {
      const total = 15;
      for (let i = 0; i < total; i++) {
        await store.enqueueJob({
          type: 'text_transform',
          payload: { text: `pg-msg-${i}`, operation: 'uppercase' }
        });
      }

      const claims = await Promise.all(
        Array.from({ length: 24 }, (_, i) =>
          store.claimNextJob({
            workerId: `pg-worker-${i}`,
            leaseDurationMs: 5000
          })
        )
      );
      const claimed = claims.filter(Boolean);
      assert.equal(claimed.length, total);
      assert.equal(new Set(claimed.map((c) => c.job.id)).size, total);
    });

    it('stores JSONB array results properly and completes jobs via WorkerRuntime', async () => {
      const { job: arrayJob } = await store.enqueueJob({
        type: 'text_transform',
        payload: { text: 'array test' }
      });
      const c = await store.claimNextJob({ workerId: 'pg-arr', leaseDurationMs: 5000 });
      const doneArr = await store.completeJob({
        jobId: arrayJob.id,
        workerId: 'pg-arr',
        leaseToken: c.leaseToken,
        result: ['a', 'b', 3]
      });
      assert.deepEqual(doneArr.result, ['a', 'b', 3]);

      const { job } = await store.enqueueJob({
        type: 'text_transform',
        payload: { text: 'Hello Postgres!', operation: 'slugify' }
      });
      const worker = new WorkerRuntime({
        store,
        workerId: 'pg-w-complete',
        concurrency: 1,
        pollIntervalMs: 25,
        logger: silentLogger
      });
      await worker.start();
      const deadline = Date.now() + 5000;
      let current;
      while (Date.now() < deadline) {
        current = await store.getJob(job.id);
        if (current.status === 'completed') break;
        await sleep(25);
      }
      await worker.stop();
      assert.equal(current.status, 'completed');
      assert.equal(current.result.output, 'hello-postgres');
    });

    it('enforces exponential backoff, DLQ ordering by dead_lettered_at, and DLQ retry', async () => {
      const t0 = 1_700_000_000_000;
      const j1 = (
        await store.enqueueJob({
          type: 'flaky_task',
          payload: { failAttempts: 10 },
          maxAttempts: 2,
          backoffBaseMs: 200,
          backoffMaxMs: 500,
          runAtMs: t0,
          now: t0
        })
      ).job;
      const j2 = (
        await store.enqueueJob({
          type: 'flaky_task',
          payload: { failAttempts: 10 },
          maxAttempts: 1,
          backoffBaseMs: 100,
          backoffMaxMs: 500,
          runAtMs: t0 + 10,
          now: t0 + 10
        })
      ).job;

      // j1 fails attempt 1 -> backoff 200ms
      const c1 = await store.claimNextJob({ workerId: 'w1', leaseDurationMs: 5000, now: t0 });
      assert.equal(c1.job.id, j1.id);
      const f1 = await store.failJob({
        jobId: j1.id,
        workerId: 'w1',
        leaseToken: c1.leaseToken,
        error: 'fail-1',
        now: t0 + 10
      });
      assert.equal(f1.deadLettered, false);
      assert.equal(f1.retryDelayMs, 200);
      assert.equal(f1.job.nextRunAtMs, t0 + 210);

      // j2 runs and dead-letters first at t0 + 50
      const c2 = await store.claimNextJob({ workerId: 'w2', leaseDurationMs: 5000, now: t0 + 50 });
      assert.equal(c2.job.id, j2.id);
      await store.failJob({
        jobId: j2.id,
        workerId: 'w2',
        leaseToken: c2.leaseToken,
        error: 'j2-dead',
        now: t0 + 60
      });

      // j1 cannot be claimed before t0 + 210
      assert.equal(await store.claimNextJob({ workerId: 'w1', leaseDurationMs: 5000, now: t0 + 209 }), null);

      // j1 dead-letters later at t0 + 220 -> should appear FIRST in listDlqJobs (dead_lettered_at DESC)
      const c3 = await store.claimNextJob({ workerId: 'w1', leaseDurationMs: 5000, now: t0 + 210 });
      const f3 = await store.failJob({
        jobId: j1.id,
        workerId: 'w1',
        leaseToken: c3.leaseToken,
        error: 'j1-dead',
        now: t0 + 220
      });
      assert.equal(f3.deadLettered, true);

      const dlq = await store.listDlqJobs();
      assert.equal(dlq.pagination.total, 2);
      assert.equal(dlq.items[0].id, j1.id);
      assert.equal(dlq.items[1].id, j2.id);

      const retried = await store.retryDlqJob(j1.id, { resetAttempts: true, now: t0 + 300 });
      assert.equal(retried.status, 'pending');
      assert.equal(retried.attempts, 0);
      assert.equal(retried.dlqRetryCount, 1);

      await assert.rejects(
        () => store.retryDlqJob(j1.id),
        (err) => err instanceof InvalidStateError && err.statusCode === 409 && err.details?.jobId === j1.id
      );
    });

    it('recovers expired leases, updates job_attempts, fences stale workers, and exposes full metrics parity', async () => {
      const t0 = 1_700_000_000_000;
      const { job } = await store.enqueueJob({
        type: 'idempotent_write',
        payload: { effectKey: 'pg-eff-1', value: { amount: 42 } },
        maxAttempts: 3,
        now: t0
      });

      const eff1 = await store.recordIdempotentEffect({
        jobId: job.id,
        effectKey: 'pg-eff-1',
        effectValue: { amount: 42 },
        workerId: 'pg-crashed',
        attempt: 1,
        now: t0 + 5
      });
      assert.equal(eff1.applied, true);
      assert.equal(eff1.duplicate, false);

      const claim1 = await store.claimNextJob({ workerId: 'pg-crashed', leaseDurationMs: 1000, now: t0 });
      assert.equal(await store.claimNextJob({ workerId: 'pg-backup', leaseDurationMs: 1000, now: t0 + 999 }), null);

      // Test explicit recoverExpiredLeases() marks job_attempts as lease_expired
      const rec = await store.recoverExpiredLeases({ now: t0 + 1001 });
      assert.deepEqual(rec.requeued, [job.id]);
      assert.deepEqual(rec.deadLettered, []);

      // Stale worker is fenced out
      await assert.rejects(
        () =>
          store.completeJob({
            jobId: job.id,
            workerId: 'pg-crashed',
            leaseToken: claim1.leaseToken,
            result: { stale: true },
            now: t0 + 1050
          }),
        (err) => err instanceof LeaseLostError && err.statusCode === 409
      );

      const claim2 = await store.claimNextJob({ workerId: 'pg-backup', leaseDurationMs: 5000, now: t0 + 1100 });
      assert.ok(claim2);
      const eff2 = await store.recordIdempotentEffect({
        jobId: job.id,
        effectKey: 'pg-eff-1',
        effectValue: { amount: 42 },
        workerId: 'pg-backup',
        attempt: 2,
        now: t0 + 1110
      });
      assert.equal(eff2.applied, false);
      assert.equal(eff2.duplicate, true);
      assert.equal(eff2.invocationCount, 2);

      await store.completeJob({
        jobId: job.id,
        workerId: 'pg-backup',
        leaseToken: claim2.leaseToken,
        result: { ok: true },
        now: t0 + 1200
      });

      const detailed = await store.getJob(job.id);
      assert.equal(detailed.attemptHistory[0].outcome, 'lease_expired');
      assert.equal(detailed.attemptHistory[1].outcome, 'completed');

      const metrics = await store.getMetrics({ windowSeconds: 60, now: t0 + 1300 });
      assert.equal(metrics.storage.driver, 'postgres');
      assert.equal(metrics.queue.readyNow, 0);
      assert.equal(metrics.queue.scheduledFuture, 0);
      assert.equal(metrics.queue.expiredLeasesPendingRecovery, 0);
      assert.equal(metrics.queue.oldestPendingAgeMs, 0);
      assert.equal(metrics.attemptsByOutcome.lease_expired, 1);
      assert.equal(metrics.attemptsByOutcome.completed, 1);
      assert.equal(metrics.rates.attemptFailureRate.numerator, 1);
      assert.equal(metrics.rates.attemptFailureRate.denominator, 2);
      assert.equal(metrics.rates.attemptFailureRate.value, 0.5);
      assert.equal(metrics.duplicates.uniqueIdempotentEffects, 1);
      assert.equal(metrics.duplicates.totalIdempotentEffectInvocations, 2);
      assert.equal(metrics.duplicates.deduplicatedDuplicateInvocations, 1);
    });

    it('dead-letters expired leases on poison-pill jobs that exhausted max_attempts', async () => {
      const t0 = 1_700_000_000_000;
      const { job } = await store.enqueueJob({
        type: 'slow_task',
        payload: { durationMs: 5000 },
        maxAttempts: 1,
        now: t0
      });

      await store.claimNextJob({ workerId: 'pg-crash', leaseDurationMs: 500, now: t0 });
      const rec = await store.recoverExpiredLeases({ now: t0 + 600 });
      assert.deepEqual(rec.deadLettered, [job.id]);

      const dead = await store.getJob(job.id);
      assert.equal(dead.status, 'dead');
      assert.equal(dead.dlqReason, 'lease_expired_max_attempts');
      assert.equal(dead.attemptHistory[0].outcome, 'lease_expired');
    });
  }
);
