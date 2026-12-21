import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  IdempotencyConflictError,
  InvalidStateError,
  LeaseLostError,
  NotFoundError
} from './errors.js';
import { computeBackoffDelayMs, computeRequestHash } from './backoff.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const SCHEMA_PATH = path.resolve(__dirname, '../../sql/postgres_schema.sql');

function toIso(ms) {
  return ms === null || ms === undefined ? null : new Date(Number(ms)).toISOString();
}

function mapJobRow(row, attempts = undefined) {
  if (!row) return null;
  const job = {
    id: row.id,
    idempotencyKey: row.idempotency_key ?? null,
    type: row.type,
    payload: row.payload_json,
    status: row.status,
    attempts: Number(row.attempts),
    maxAttempts: Number(row.max_attempts),
    recoveryCount: Number(row.recovery_count),
    backoffBaseMs: Number(row.backoff_base_ms),
    backoffMaxMs: Number(row.backoff_max_ms),
    nextRunAt: toIso(row.next_run_at),
    nextRunAtMs: row.next_run_at === null || row.next_run_at === undefined ? null : Number(row.next_run_at),
    workerId: row.worker_id ?? null,
    leaseExpiresAt: toIso(row.lease_expires_at),
    leaseExpiresAtMs:
      row.lease_expires_at === null || row.lease_expires_at === undefined ? null : Number(row.lease_expires_at),
    result: row.result_json ?? null,
    lastError: row.last_error ?? null,
    dlqReason: row.dlq_reason ?? null,
    deadLetteredAt: toIso(row.dead_lettered_at),
    dlqRetryCount: Number(row.dlq_retry_count),
    createdAt: toIso(row.created_at),
    updatedAt: toIso(row.updated_at),
    startedAt: toIso(row.started_at),
    completedAt: toIso(row.completed_at)
  };
  if (attempts !== undefined) job.attemptHistory = attempts;
  return job;
}

function rateObj(numerator, denominator, formula) {
  const value = denominator > 0 ? Number((numerator / denominator).toFixed(4)) : 0;
  return { value, percentage: Number((value * 100).toFixed(2)), numerator, denominator, formula };
}

/**
 * PostgreSQL durable store adapter using FOR UPDATE SKIP LOCKED for safe
 * multi-host concurrent job claiming. Requires optional dependency `pg`.
 */
export class PostgresJobStore {
  constructor({
    connectionString,
    ssl = false,
    defaultMaxAttempts = 3,
    backoffBaseMs = 500,
    backoffMaxMs = 30_000,
    backoffJitterRatio = 0
  }) {
    this.driver = 'postgres';
    this.connectionString = connectionString;
    this.ssl = Boolean(ssl);
    this.defaultMaxAttempts = defaultMaxAttempts;
    this.backoffBaseMs = backoffBaseMs;
    this.backoffMaxMs = backoffMaxMs;
    this.backoffJitterRatio = backoffJitterRatio;
    this.pool = null;
  }

  async init() {
    if (this.pool) return;
    let pg;
    try {
      pg = await import('pg');
    } catch {
      throw new Error(
        'PostgreSQL driver requires optional package "pg". Run "npm install pg" or set STORAGE_DRIVER=sqlite.'
      );
    }
    const Pool = pg.default?.Pool || pg.Pool;
    const poolConfig = { connectionString: this.connectionString };
    if (this.ssl) {
      // Required for managed Postgres providers (e.g. Render) that use self-signed TLS certs.
      poolConfig.ssl = { rejectUnauthorized: false };
    }
    this.pool = new Pool(poolConfig);
    const schemaSql = fs.readFileSync(SCHEMA_PATH, 'utf8');
    // Advisory lock prevents DDL races when API and workers boot together against a fresh database.
    await this._withTx(async (client) => {
      await client.query('SELECT pg_advisory_xact_lock(849201736)');
      await client.query(schemaSql);
    });
  }

  async _withTx(fn) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const result = await fn(client);
      await client.query('COMMIT');
      return result;
    } catch (err) {
      await client.query('ROLLBACK').catch(() => {});
      throw err;
    } finally {
      client.release();
    }
  }

  async ping() {
    if (!this.pool) {
      throw new Error('PostgresJobStore is not initialized or has been closed');
    }
    const start = Date.now();
    const res = await this.pool.query('SELECT 1 AS ok');
    return {
      driver: this.driver,
      reachable: res.rows[0]?.ok === 1,
      latencyMs: Date.now() - start
    };
  }

  async close() {
    if (this.pool) {
      await this.pool.end();
      this.pool = null;
    }
  }

  async enqueueJob({
    type,
    payload,
    idempotencyKey = null,
    maxAttempts = this.defaultMaxAttempts,
    backoffBaseMs = this.backoffBaseMs,
    backoffMaxMs = this.backoffMaxMs,
    now = Date.now(),
    runAtMs = now
  }) {
    const requestHash = computeRequestHash({ type, payload, maxAttempts, backoffBaseMs, backoffMaxMs });
    return this._withTx(async (client) => {
      if (idempotencyKey !== null && idempotencyKey !== undefined) {
        const existing = await client.query('SELECT * FROM jobs WHERE idempotency_key = $1', [idempotencyKey]);
        if (existing.rows[0]) {
          if (existing.rows[0].request_hash !== requestHash) {
            throw new IdempotencyConflictError(idempotencyKey, existing.rows[0].id);
          }
          return { job: mapJobRow(existing.rows[0]), replayed: true };
        }
      }
      const id = `job_${crypto.randomUUID()}`;
      const inserted = await client.query(
        `INSERT INTO jobs (
          id, idempotency_key, request_hash, type, payload_json,
          status, attempts, max_attempts, recovery_count,
          backoff_base_ms, backoff_max_ms, next_run_at,
          created_at, updated_at
        ) VALUES ($1,$2,$3,$4,$5::jsonb,'pending',0,$6,0,$7,$8,$9,$10,$10)
        ON CONFLICT (idempotency_key) DO NOTHING
        RETURNING *`,
        [id, idempotencyKey, requestHash, type, JSON.stringify(payload), maxAttempts, backoffBaseMs, backoffMaxMs, runAtMs, now]
      );
      if (inserted.rows[0]) {
        return { job: mapJobRow(inserted.rows[0]), replayed: false };
      }
      // Concurrent insert won the unique constraint race on idempotency_key.
      const raced = await client.query('SELECT * FROM jobs WHERE idempotency_key = $1', [idempotencyKey]);
      if (raced.rows[0]) {
        if (raced.rows[0].request_hash !== requestHash) {
          throw new IdempotencyConflictError(idempotencyKey, raced.rows[0].id);
        }
        return { job: mapJobRow(raced.rows[0]), replayed: true };
      }
      throw new Error(`Failed to insert or reload job for idempotency key "${idempotencyKey}"`);
    });
  }

  async getJob(id, { includeAttempts = true } = {}) {
    const res = await this.pool.query('SELECT * FROM jobs WHERE id = $1', [id]);
    if (!res.rows[0]) return null;
    if (!includeAttempts) return mapJobRow(res.rows[0]);
    const att = await this.pool.query('SELECT * FROM job_attempts WHERE job_id = $1 ORDER BY id ASC', [id]);
    return mapJobRow(
      res.rows[0],
      att.rows.map((r) => ({
        id: Number(r.id),
        jobId: r.job_id,
        attemptNumber: Number(r.attempt_number),
        workerId: r.worker_id,
        leaseToken: r.lease_token,
        outcome: r.outcome,
        error: r.error ?? null,
        durationMs: r.duration_ms === null ? null : Number(r.duration_ms),
        recoveredFromExpiry: Boolean(r.recovered_from_expiry),
        startedAt: toIso(r.started_at),
        finishedAt: toIso(r.finished_at)
      }))
    );
  }

  async listJobs({ status = null, type = null, workerId = null, idempotencyKey = null, limit = 20, offset = 0, sort = 'created_at_desc' } = {}) {
    const conds = [];
    const vals = [];
    if (status) { vals.push(status); conds.push(`status = $${vals.length}`); }
    if (type) { vals.push(type); conds.push(`type = $${vals.length}`); }
    if (workerId) { vals.push(workerId); conds.push(`worker_id = $${vals.length}`); }
    if (idempotencyKey) { vals.push(idempotencyKey); conds.push(`idempotency_key = $${vals.length}`); }
    const whereSql = conds.length ? `WHERE ${conds.join(' AND ')}` : '';
    const orderSql = sort === 'created_at_asc' ? 'ORDER BY created_at ASC, id ASC' : 'ORDER BY created_at DESC, id DESC';
    const total = Number((await this.pool.query(`SELECT COUNT(*) AS total FROM jobs ${whereSql}`, vals)).rows[0].total);
    vals.push(limit, offset);
    const rows = (await this.pool.query(`SELECT * FROM jobs ${whereSql} ${orderSql} LIMIT $${vals.length - 1} OFFSET $${vals.length}`, vals)).rows;
    return {
      items: rows.map((r) => mapJobRow(r)),
      pagination: { limit, offset, total, hasMore: offset + rows.length < total }
    };
  }

  async listDlqJobs({ type = null, limit = 20, offset = 0 } = {}) {
    const conds = [`status = 'dead'`];
    const vals = [];
    if (type) { vals.push(type); conds.push(`type = $${vals.length}`); }
    const whereSql = `WHERE ${conds.join(' AND ')}`;
    const total = Number((await this.pool.query(`SELECT COUNT(*) AS total FROM jobs ${whereSql}`, vals)).rows[0].total);
    vals.push(limit, offset);
    const rows = (
      await this.pool.query(
        `SELECT * FROM jobs ${whereSql} ORDER BY dead_lettered_at DESC, updated_at DESC LIMIT $${vals.length - 1} OFFSET $${vals.length}`,
        vals
      )
    ).rows;
    return {
      items: rows.map((r) => mapJobRow(r)),
      pagination: { limit, offset, total, hasMore: offset + rows.length < total }
    };
  }

  async retryDlqJob(id, { resetAttempts = true, maxAttempts = null, delayMs = 0, now = Date.now() } = {}) {
    return this._withTx(async (client) => {
      const existing = (await client.query('SELECT * FROM jobs WHERE id = $1 FOR UPDATE', [id])).rows[0];
      if (!existing) throw new NotFoundError(`Job "${id}" not found`);
      if (existing.status !== 'dead') {
        throw new InvalidStateError(
          `Only dead-lettered jobs can be retried via DLQ endpoint (current status: "${existing.status}")`,
          { jobId: id, status: existing.status }
        );
      }
      const nextMax = maxAttempts ?? (resetAttempts ? Number(existing.max_attempts) : Number(existing.max_attempts) + 1);
      const nextAttempts = resetAttempts ? 0 : Number(existing.attempts);
      const updated = (
        await client.query(
          `UPDATE jobs SET status='pending', attempts=$1, max_attempts=$2, next_run_at=$3,
           worker_id=NULL, lease_token=NULL, lease_expires_at=NULL, last_error=NULL,
           dlq_reason=NULL, dead_lettered_at=NULL, dlq_retry_count=dlq_retry_count+1, updated_at=$4
           WHERE id=$5 AND status='dead' RETURNING *`,
          [nextAttempts, nextMax, now + Math.max(0, delayMs), now, id]
        )
      ).rows[0];
      return mapJobRow(updated);
    });
  }

  async claimNextJob({ workerId, leaseDurationMs, now = Date.now() }) {
    return this._withTx(async (client) => {
      // Dead-letter expired jobs that already reached max_attempts.
      const exhausted = (
        await client.query(
          `SELECT id, lease_token FROM jobs
           WHERE status='running' AND lease_expires_at IS NOT NULL AND lease_expires_at <= $1 AND attempts >= max_attempts
           FOR UPDATE SKIP LOCKED`,
          [now]
        )
      ).rows;
      for (const row of exhausted) {
        await client.query(
          `UPDATE job_attempts SET outcome='lease_expired', error='Worker lease expired after reaching max attempts',
           duration_ms=COALESCE(duration_ms, $1 - started_at), finished_at=COALESCE(finished_at, $1)
           WHERE lease_token=$2 AND outcome='claimed'`,
          [now, row.lease_token]
        );
        await client.query(
          `UPDATE jobs SET status='dead', worker_id=NULL, lease_token=NULL, lease_expires_at=NULL,
           next_run_at=NULL, last_error='Worker lease expired after reaching max attempts',
           dlq_reason='lease_expired_max_attempts', dead_lettered_at=$1, recovery_count=recovery_count+1, updated_at=$1
           WHERE id=$2`,
          [now, row.id]
        );
      }

      const candidate = (
        await client.query(
          `SELECT * FROM jobs
           WHERE (status='running' AND lease_expires_at IS NOT NULL AND lease_expires_at <= $1 AND attempts < max_attempts)
              OR (status='pending' AND (next_run_at IS NULL OR next_run_at <= $1))
           ORDER BY CASE WHEN status='running' THEN 0 ELSE 1 END ASC,
                    COALESCE(next_run_at, lease_expires_at, created_at) ASC,
                    created_at ASC
           FOR UPDATE SKIP LOCKED
           LIMIT 1`,
          [now]
        )
      ).rows[0];
      if (!candidate) return null;

      const recovered = candidate.status === 'running';
      const newLeaseToken = `lease_${crypto.randomUUID()}`;
      if (recovered && candidate.lease_token) {
        await client.query(
          `UPDATE job_attempts SET outcome='lease_expired', error='Worker lease expired; reclaimed',
           duration_ms=COALESCE(duration_ms, $1 - started_at), finished_at=COALESCE(finished_at, $1)
           WHERE lease_token=$2 AND outcome='claimed'`,
          [now, candidate.lease_token]
        );
      }
      const updated = (
        await client.query(
          `UPDATE jobs SET status='running', attempts=attempts+1, recovery_count=recovery_count+$1,
           worker_id=$2, lease_token=$3, lease_expires_at=$4, started_at=COALESCE(started_at, $5), updated_at=$5
           WHERE id=$6 RETURNING *`,
          [recovered ? 1 : 0, workerId, newLeaseToken, now + leaseDurationMs, now, candidate.id]
        )
      ).rows[0];
      await client.query(
        `INSERT INTO job_attempts (job_id, attempt_number, worker_id, lease_token, outcome, recovered_from_expiry, started_at)
         VALUES ($1,$2,$3,$4,'claimed',$5,$6)`,
        [updated.id, updated.attempts, workerId, newLeaseToken, recovered, now]
      );
      return { job: mapJobRow(updated), leaseToken: newLeaseToken, recovered };
    });
  }

  async heartbeatJob({ jobId, workerId, leaseToken, leaseDurationMs, now = Date.now() }) {
    const res = await this.pool.query(
      `UPDATE jobs SET lease_expires_at=$1, updated_at=$2
       WHERE id=$3 AND status='running' AND worker_id=$4 AND lease_token=$5`,
      [now + leaseDurationMs, now, jobId, workerId, leaseToken]
    );
    return res.rowCount > 0;
  }

  async completeJob({ jobId, workerId, leaseToken, result, durationMs = 0, now = Date.now() }) {
    return this._withTx(async (client) => {
      const updated = (
        await client.query(
          `UPDATE jobs SET status='completed', result_json=$1::jsonb, last_error=NULL, dlq_reason=NULL,
           lease_token=NULL, lease_expires_at=NULL, next_run_at=NULL, completed_at=$2, updated_at=$2
           WHERE id=$3 AND status='running' AND worker_id=$4 AND lease_token=$5 RETURNING *`,
          [JSON.stringify(result ?? null), now, jobId, workerId, leaseToken]
        )
      ).rows[0];
      if (!updated) throw new LeaseLostError(jobId, workerId);
      await client.query(
        `UPDATE job_attempts SET outcome='completed', duration_ms=$1, finished_at=$2 WHERE lease_token=$3`,
        [Math.max(0, Math.round(durationMs)), now, leaseToken]
      );
      await client.query(
        `UPDATE workers SET jobs_completed=jobs_completed+1, last_heartbeat_at=$1 WHERE worker_id=$2`,
        [now, workerId]
      );
      return mapJobRow(updated);
    });
  }

  async failJob({ jobId, workerId, leaseToken, error, durationMs = 0, retryable = true, jitterRatio = this.backoffJitterRatio, now = Date.now() }) {
    const errorMessage = error instanceof Error ? error.message : String(error || 'Unknown error');
    return this._withTx(async (client) => {
      const current = (
        await client.query(
          `SELECT * FROM jobs WHERE id=$1 AND status='running' AND worker_id=$2 AND lease_token=$3 FOR UPDATE`,
          [jobId, workerId, leaseToken]
        )
      ).rows[0];
      if (!current) throw new LeaseLostError(jobId, workerId);
      const exhausted = !retryable || Number(current.attempts) >= Number(current.max_attempts);
      let updated;
      let retryDelayMs = null;
      if (exhausted) {
        const dlqReason = !retryable ? 'non_retryable_error' : 'max_attempts_exceeded';
        updated = (
          await client.query(
            `UPDATE jobs SET status='dead', last_error=$1, dlq_reason=$2, dead_lettered_at=$3,
             worker_id=NULL, lease_token=NULL, lease_expires_at=NULL, next_run_at=NULL, updated_at=$3
             WHERE id=$4 RETURNING *`,
            [errorMessage, dlqReason, now, jobId]
          )
        ).rows[0];
      } else {
        retryDelayMs = computeBackoffDelayMs({
          attempt: Number(current.attempts),
          baseMs: Number(current.backoff_base_ms),
          maxMs: Number(current.backoff_max_ms),
          jitterRatio
        });
        updated = (
          await client.query(
            `UPDATE jobs SET status='pending', last_error=$1, worker_id=NULL, lease_token=NULL,
             lease_expires_at=NULL, next_run_at=$2, updated_at=$3 WHERE id=$4 RETURNING *`,
            [errorMessage, now + retryDelayMs, now, jobId]
          )
        ).rows[0];
      }
      await client.query(
        `UPDATE job_attempts SET outcome='failed', error=$1, duration_ms=$2, finished_at=$3 WHERE lease_token=$4`,
        [errorMessage, Math.max(0, Math.round(durationMs)), now, leaseToken]
      );
      await client.query(
        `UPDATE workers SET jobs_failed=jobs_failed+1, last_heartbeat_at=$1 WHERE worker_id=$2`,
        [now, workerId]
      );
      return { job: mapJobRow(updated), deadLettered: exhausted, retryDelayMs };
    });
  }

  async releaseJob({ jobId, workerId, leaseToken, reason = 'graceful_shutdown', durationMs = 0, refundAttempt = true, now = Date.now() }) {
    return this._withTx(async (client) => {
      const updated = (
        await client.query(
          `UPDATE jobs SET status='pending',
           attempts = CASE WHEN $1 THEN GREATEST(0, attempts - 1) ELSE attempts END,
           worker_id=NULL, lease_token=NULL, lease_expires_at=NULL, next_run_at=$2, updated_at=$2
           WHERE id=$3 AND status='running' AND worker_id=$4 AND lease_token=$5 RETURNING *`,
          [refundAttempt, now, jobId, workerId, leaseToken]
        )
      ).rows[0];
      if (!updated) return null;
      await client.query(
        `UPDATE job_attempts SET outcome='released', error=$1, duration_ms=$2, finished_at=$3 WHERE lease_token=$4`,
        [reason, Math.max(0, Math.round(durationMs)), now, leaseToken]
      );
      await client.query(
        `UPDATE workers SET jobs_released=jobs_released+1, last_heartbeat_at=$1 WHERE worker_id=$2`,
        [now, workerId]
      );
      return mapJobRow(updated);
    });
  }

  async recordIdempotentEffect({ jobId, effectKey, effectValue, workerId, attempt, now = Date.now() }) {
    return this._withTx(async (client) => {
      const inserted = await client.query(
        `INSERT INTO handler_effects (job_id, effect_key, effect_value_json, invocation_count, applied_by_worker_id, applied_attempt, first_applied_at, last_invoked_at)
         VALUES ($1,$2,$3::jsonb,1,$4,$5,$6,$6)
         ON CONFLICT (job_id, effect_key) DO UPDATE SET
           invocation_count = handler_effects.invocation_count + 1,
           last_invoked_at = EXCLUDED.last_invoked_at
         RETURNING *, (xmax = 0) AS applied`,
        [jobId, effectKey, JSON.stringify(effectValue ?? null), workerId, attempt, now]
      );
      const row = inserted.rows[0];
      return {
        applied: Boolean(row.applied),
        duplicate: !row.applied,
        invocationCount: Number(row.invocation_count),
        appliedByWorkerId: row.applied_by_worker_id,
        appliedAttempt: Number(row.applied_attempt),
        storedValue: row.effect_value_json,
        firstAppliedAt: toIso(row.first_applied_at),
        lastInvokedAt: toIso(row.last_invoked_at)
      };
    });
  }

  async registerWorker({ workerId, pid = process.pid, hostname = '', concurrency = 1, now = Date.now() }) {
    await this.pool.query(
      `INSERT INTO workers (worker_id, pid, hostname, concurrency, status, jobs_completed, jobs_failed, jobs_released, last_heartbeat_at, started_at, stopped_at)
       VALUES ($1,$2,$3,$4,'active',0,0,0,$5,$5,NULL)
       ON CONFLICT (worker_id) DO UPDATE SET pid=$2, hostname=$3, concurrency=$4, status='active', last_heartbeat_at=$5, started_at=$5, stopped_at=NULL`,
      [workerId, pid, hostname, concurrency, now]
    );
  }

  async heartbeatWorker({ workerId, status = 'active', now = Date.now() }) {
    await this.pool.query(`UPDATE workers SET status=$1, last_heartbeat_at=$2 WHERE worker_id=$3`, [status, now, workerId]);
  }

  async markWorkerStopped({ workerId, now = Date.now() }) {
    await this.pool.query(`UPDATE workers SET status='stopped', last_heartbeat_at=$1, stopped_at=$1 WHERE worker_id=$2`, [now, workerId]);
  }

  async listWorkers({ staleMs = 15_000, now = Date.now() } = {}) {
    const rows = (await this.pool.query('SELECT * FROM workers ORDER BY started_at DESC, worker_id ASC')).rows;
    return rows.map((row) => {
      const ageMs = Math.max(0, now - Number(row.last_heartbeat_at));
      const stale = row.status === 'active' && ageMs > staleMs;
      return {
        workerId: row.worker_id,
        pid: row.pid === null ? null : Number(row.pid),
        hostname: row.hostname ?? null,
        concurrency: Number(row.concurrency),
        status: row.status,
        healthy: row.status === 'active' && !stale,
        stale,
        heartbeatAgeMs: ageMs,
        jobsCompleted: Number(row.jobs_completed),
        jobsFailed: Number(row.jobs_failed),
        jobsReleased: Number(row.jobs_released),
        lastHeartbeatAt: toIso(row.last_heartbeat_at),
        startedAt: toIso(row.started_at),
        stoppedAt: toIso(row.stopped_at)
      };
    });
  }

  async recoverExpiredLeases({ now = Date.now() } = {}) {
    return this._withTx(async (client) => {
      const deadRows = (
        await client.query(
          `SELECT id, lease_token FROM jobs
           WHERE status='running' AND lease_expires_at IS NOT NULL AND lease_expires_at <= $1 AND attempts >= max_attempts
           FOR UPDATE SKIP LOCKED`,
          [now]
        )
      ).rows;
      const dead = [];
      for (const row of deadRows) {
        if (row.lease_token) {
          await client.query(
            `UPDATE job_attempts SET outcome='lease_expired',
             error=COALESCE(error, 'Worker lease expired after reaching max attempts'),
             duration_ms=CASE WHEN finished_at IS NULL THEN $1 - started_at ELSE duration_ms END,
             finished_at=COALESCE(finished_at, $1)
             WHERE lease_token=$2 AND outcome='claimed'`,
            [now, row.lease_token]
          );
        }
        await client.query(
          `UPDATE jobs SET status='dead', worker_id=NULL, lease_token=NULL, lease_expires_at=NULL,
           next_run_at=NULL, last_error='Worker lease expired after reaching max attempts',
           dlq_reason='lease_expired_max_attempts', dead_lettered_at=$1, recovery_count=recovery_count+1, updated_at=$1
           WHERE id=$2`,
          [now, row.id]
        );
        dead.push(row.id);
      }

      const reclaimRows = (
        await client.query(
          `SELECT id, lease_token FROM jobs
           WHERE status='running' AND lease_expires_at IS NOT NULL AND lease_expires_at <= $1 AND attempts < max_attempts
           FOR UPDATE SKIP LOCKED`,
          [now]
        )
      ).rows;
      const requeued = [];
      for (const row of reclaimRows) {
        if (row.lease_token) {
          await client.query(
            `UPDATE job_attempts SET outcome='lease_expired',
             error=COALESCE(error, 'Worker lease expired; requeued for recovery'),
             duration_ms=CASE WHEN finished_at IS NULL THEN $1 - started_at ELSE duration_ms END,
             finished_at=COALESCE(finished_at, $1)
             WHERE lease_token=$2 AND outcome='claimed'`,
            [now, row.lease_token]
          );
        }
        await client.query(
          `UPDATE jobs SET status='pending', worker_id=NULL, lease_token=NULL, lease_expires_at=NULL,
           next_run_at=$1, recovery_count=recovery_count+1, updated_at=$1
           WHERE id=$2`,
          [now, row.id]
        );
        requeued.push(row.id);
      }
      return { requeued, deadLettered: dead };
    });
  }

  async getMetrics({ windowSeconds = 60, staleMs = 15_000, now = Date.now() } = {}) {
    const windowStart = now - windowSeconds * 1000;
    const countsByStatus = { pending: 0, running: 0, completed: 0, dead: 0 };
    for (const r of (await this.pool.query('SELECT status, COUNT(*) AS c FROM jobs GROUP BY status')).rows) {
      countsByStatus[r.status] = Number(r.c);
    }
    const readyNow = Number(
      (await this.pool.query(`SELECT COUNT(*) AS c FROM jobs WHERE status='pending' AND (next_run_at IS NULL OR next_run_at <= $1)`, [now])).rows[0].c
    );
    const scheduledFuture = Math.max(0, countsByStatus.pending - readyNow);
    const expiredLeasesPendingRecovery = Number(
      (await this.pool.query(`SELECT COUNT(*) AS c FROM jobs WHERE status='running' AND lease_expires_at IS NOT NULL AND lease_expires_at <= $1`, [now])).rows[0].c
    );
    const oldestPendingRow = (await this.pool.query(`SELECT MIN(created_at) AS oldest FROM jobs WHERE status='pending'`)).rows[0];
    const oldestPendingAgeMs =
      oldestPendingRow?.oldest !== null && oldestPendingRow?.oldest !== undefined
        ? Math.max(0, now - Number(oldestPendingRow.oldest))
        : 0;
    const completedInWindow = Number(
      (await this.pool.query(`SELECT COUNT(*) AS c FROM jobs WHERE status='completed' AND completed_at >= $1 AND completed_at <= $2`, [windowStart, now])).rows[0].c
    );
    const deadLetteredInWindow = Number(
      (await this.pool.query(`SELECT COUNT(*) AS c FROM jobs WHERE status='dead' AND dead_lettered_at >= $1 AND dead_lettered_at <= $2`, [windowStart, now])).rows[0].c
    );
    const failedAttemptsInWindow = Number(
      (await this.pool.query(`SELECT COUNT(*) AS c FROM job_attempts WHERE outcome='failed' AND finished_at >= $1 AND finished_at <= $2`, [windowStart, now])).rows[0].c
    );
    const attemptsByOutcome = {
      claimed: 0,
      completed: 0,
      failed: 0,
      released: 0,
      lease_expired: 0,
      dead_lettered: 0
    };
    for (const r of (await this.pool.query('SELECT outcome, COUNT(*) AS c FROM job_attempts GROUP BY outcome')).rows) {
      attemptsByOutcome[r.outcome] = Number(r.c);
    }
    const finalizedAttempts =
      attemptsByOutcome.completed +
      attemptsByOutcome.failed +
      attemptsByOutcome.lease_expired +
      attemptsByOutcome.dead_lettered;
    const retryRow = (
      await this.pool.query(
        `SELECT SUM(CASE WHEN attempts>=1 THEN 1 ELSE 0 END) AS started,
                SUM(CASE WHEN attempts>1 OR recovery_count>0 THEN 1 ELSE 0 END) AS retried,
                SUM(CASE WHEN attempts>1 THEN attempts-1 ELSE 0 END) AS extra,
                SUM(recovery_count) AS recoveries FROM jobs`
      )
    ).rows[0];
    const effectSummary = (
      await this.pool.query(
        `SELECT COUNT(*) AS unique_effects,
                COALESCE(SUM(invocation_count), 0) AS total_invocations,
                COALESCE(SUM(CASE WHEN invocation_count > 1 THEN invocation_count - 1 ELSE 0 END), 0) AS deduplicated_duplicates
         FROM handler_effects`
      )
    ).rows[0];
    const workers = await this.listWorkers({ staleMs, now });
    const terminal = countsByStatus.completed + countsByStatus.dead;
    const started = Number(retryRow.started || 0);
    const retried = Number(retryRow.retried || 0);
    return {
      timestamp: toIso(now),
      storage: { driver: this.driver },
      window: { seconds: windowSeconds, start: toIso(windowStart), end: toIso(now) },
      throughput: {
        completedInWindow,
        completedPerMinute: Number((completedInWindow / (windowSeconds / 60)).toFixed(2)),
        deadLetteredInWindow,
        failedAttemptsInWindow
      },
      rates: {
        failureRate: rateObj(countsByStatus.dead, terminal, 'dead_jobs / (completed_jobs + dead_jobs)'),
        attemptFailureRate: rateObj(
          attemptsByOutcome.failed + attemptsByOutcome.lease_expired,
          finalizedAttempts,
          '(failed_attempts + lease_expired_attempts) / finalized_attempts'
        ),
        retryRate: rateObj(retried, started, 'jobs_with_attempts_gt_1_or_recovery / jobs_started')
      },
      queue: {
        depth: countsByStatus.pending + countsByStatus.running,
        pending: countsByStatus.pending,
        readyNow,
        scheduledFuture,
        running: countsByStatus.running,
        expiredLeasesPendingRecovery,
        completed: countsByStatus.completed,
        dead: countsByStatus.dead,
        total: terminal + countsByStatus.pending + countsByStatus.running,
        oldestPendingAgeMs
      },
      countsByStatus,
      attemptsByOutcome,
      duplicates: {
        jobsWithMultipleAttempts: retried,
        totalExtraAttempts: Number(retryRow.extra || 0),
        leaseExpiredRecoveries: Number(retryRow.recoveries || 0),
        uniqueIdempotentEffects: Number(effectSummary?.unique_effects || 0),
        totalIdempotentEffectInvocations: Number(effectSummary?.total_invocations || 0),
        deduplicatedDuplicateInvocations: Number(effectSummary?.deduplicated_duplicates || 0)
      },
      workers: {
        total: workers.length,
        active: workers.filter((w) => w.status === 'active').length,
        draining: workers.filter((w) => w.status === 'draining').length,
        stopped: workers.filter((w) => w.status === 'stopped').length,
        stale: workers.filter((w) => w.stale).length,
        healthy: workers.filter((w) => w.healthy).length,
        staleThresholdMs: staleMs,
        items: workers
      }
    };
  }
}
