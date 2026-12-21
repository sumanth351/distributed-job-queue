import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { DatabaseSync } from 'node:sqlite';
import {
  IdempotencyConflictError,
  InvalidStateError,
  LeaseLostError,
  NotFoundError
} from './errors.js';
import { computeBackoffDelayMs, computeRequestHash } from './backoff.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const SCHEMA_PATH = path.resolve(__dirname, '../../sql/sqlite_schema.sql');

const SLEEP_BUFFER = new Int32Array(new SharedArrayBuffer(4));

function sleepSync(ms) {
  Atomics.wait(SLEEP_BUFFER, 0, 0, ms);
}

function isBusyError(err) {
  if (!err) return false;
  const msg = String(err.message || '');
  return err.errcode === 5 || err.errcode === 6 || msg.includes('SQLITE_BUSY') || msg.includes('database is locked');
}

function toIso(ms) {
  return ms === null || ms === undefined ? null : new Date(Number(ms)).toISOString();
}

function safeJsonParse(raw, fallback = null) {
  if (raw === null || raw === undefined) return fallback;
  try {
    return JSON.parse(raw);
  } catch {
    return fallback;
  }
}

function mapJobRow(row, attempts = undefined) {
  if (!row) return null;
  const job = {
    id: row.id,
    idempotencyKey: row.idempotency_key ?? null,
    type: row.type,
    payload: safeJsonParse(row.payload_json, null),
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
    result: row.result_json !== null && row.result_json !== undefined ? safeJsonParse(row.result_json, null) : null,
    lastError: row.last_error ?? null,
    dlqReason: row.dlq_reason ?? null,
    deadLetteredAt: toIso(row.dead_lettered_at),
    dlqRetryCount: Number(row.dlq_retry_count),
    createdAt: toIso(row.created_at),
    updatedAt: toIso(row.updated_at),
    startedAt: toIso(row.started_at),
    completedAt: toIso(row.completed_at)
  };
  if (attempts !== undefined) {
    job.attemptHistory = attempts;
  }
  return job;
}

function mapAttemptRow(row) {
  return {
    id: Number(row.id),
    jobId: row.job_id,
    attemptNumber: Number(row.attempt_number),
    workerId: row.worker_id,
    leaseToken: row.lease_token,
    outcome: row.outcome,
    error: row.error ?? null,
    durationMs: row.duration_ms === null || row.duration_ms === undefined ? null : Number(row.duration_ms),
    recoveredFromExpiry: Boolean(row.recovered_from_expiry),
    startedAt: toIso(row.started_at),
    finishedAt: toIso(row.finished_at)
  };
}

function mapWorkerRow(row, staleMs, now) {
  const lastHbMs = Number(row.last_heartbeat_at);
  const ageMs = Math.max(0, now - lastHbMs);
  const stale = row.status === 'active' && ageMs > staleMs;
  const healthy = row.status === 'active' && !stale;
  return {
    workerId: row.worker_id,
    pid: row.pid === null || row.pid === undefined ? null : Number(row.pid),
    hostname: row.hostname ?? null,
    concurrency: Number(row.concurrency),
    status: row.status,
    healthy,
    stale,
    heartbeatAgeMs: ageMs,
    jobsCompleted: Number(row.jobs_completed),
    jobsFailed: Number(row.jobs_failed),
    jobsReleased: Number(row.jobs_released),
    lastHeartbeatAt: toIso(lastHbMs),
    startedAt: toIso(row.started_at),
    stoppedAt: toIso(row.stopped_at)
  };
}

function rateObj(numerator, denominator, formula) {
  const value = denominator > 0 ? Number((numerator / denominator).toFixed(4)) : 0;
  return {
    value,
    percentage: Number((value * 100).toFixed(2)),
    numerator,
    denominator,
    formula
  };
}

export class SqliteJobStore {
  constructor({
    dbPath,
    busyTimeoutMs = 5_000,
    defaultMaxAttempts = 3,
    backoffBaseMs = 500,
    backoffMaxMs = 30_000,
    backoffJitterRatio = 0
  }) {
    this.driver = 'sqlite';
    this.dbPath = dbPath;
    this.busyTimeoutMs = busyTimeoutMs;
    this.defaultMaxAttempts = defaultMaxAttempts;
    this.backoffBaseMs = backoffBaseMs;
    this.backoffMaxMs = backoffMaxMs;
    this.backoffJitterRatio = backoffJitterRatio;
    this.db = null;
    this.closed = false;
  }

  async init() {
    if (this.db) return;
    if (this.dbPath !== ':memory:') {
      fs.mkdirSync(path.dirname(this.dbPath), { recursive: true });
    }
    const schemaSql = fs.readFileSync(SCHEMA_PATH, 'utf8');
    let lastErr;
    for (let attempt = 0; attempt < 20; attempt++) {
      let db = null;
      try {
        db = new DatabaseSync(this.dbPath);
        db.exec(`PRAGMA busy_timeout = ${this.busyTimeoutMs};`);
        db.exec('PRAGMA foreign_keys = ON;');
        if (this.dbPath !== ':memory:') {
          db.exec('PRAGMA journal_mode = WAL;');
          db.exec('PRAGMA synchronous = FULL;');
        }
        db.exec(schemaSql);
        this.db = db;
        this.closed = false;
        return;
      } catch (err) {
        lastErr = err;
        if (db) {
          try {
            db.close();
          } catch {
            // ignore close error during retry
          }
        }
        if (!isBusyError(err)) throw err;
        sleepSync(25 + attempt * 20);
      }
    }
    throw lastErr;
  }

  _ensureOpen() {
    if (!this.db || this.closed) {
      throw new Error('SqliteJobStore is not initialized or has been closed');
    }
  }

  _withImmediateTx(fn) {
    this._ensureOpen();
    let lastErr;
    for (let attempt = 0; attempt < 20; attempt++) {
      let began = false;
      try {
        this.db.exec('BEGIN IMMEDIATE;');
        began = true;
        const result = fn(this.db);
        this.db.exec('COMMIT;');
        return result;
      } catch (err) {
        if (began) {
          try {
            this.db.exec('ROLLBACK;');
          } catch {
            // ignore rollback error
          }
        }
        lastErr = err;
        if (!isBusyError(err)) throw err;
        sleepSync(15 + Math.min(200, attempt * 15));
      }
    }
    throw lastErr;
  }

  async ping() {
    this._ensureOpen();
    const start = Date.now();
    const row = this.db.prepare('SELECT 1 AS ok').get();
    return {
      driver: this.driver,
      reachable: row?.ok === 1,
      latencyMs: Date.now() - start,
      path: this.dbPath
    };
  }

  async close() {
    if (this.db && !this.closed) {
      this.closed = true;
      this.db.close();
      this.db = null;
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
    const requestHash = computeRequestHash({
      type,
      payload,
      maxAttempts,
      backoffBaseMs,
      backoffMaxMs
    });

    return this._withImmediateTx((db) => {
      if (idempotencyKey !== null && idempotencyKey !== undefined) {
        const existing = db
          .prepare('SELECT * FROM jobs WHERE idempotency_key = ?')
          .get(idempotencyKey);
        if (existing) {
          if (existing.request_hash !== requestHash) {
            throw new IdempotencyConflictError(idempotencyKey, existing.id);
          }
          return {
            job: mapJobRow(existing),
            replayed: true
          };
        }
      }

      const id = `job_${crypto.randomUUID()}`;
      const inserted = db
        .prepare(
          `INSERT INTO jobs (
            id, idempotency_key, request_hash, type, payload_json,
            status, attempts, max_attempts, recovery_count,
            backoff_base_ms, backoff_max_ms, next_run_at,
            created_at, updated_at
          ) VALUES (?, ?, ?, ?, ?, 'pending', 0, ?, 0, ?, ?, ?, ?, ?)
          RETURNING *`
        )
        .get(
          id,
          idempotencyKey,
          requestHash,
          type,
          JSON.stringify(payload),
          maxAttempts,
          backoffBaseMs,
          backoffMaxMs,
          runAtMs,
          now,
          now
        );

      return {
        job: mapJobRow(inserted),
        replayed: false
      };
    });
  }

  async getJob(id, { includeAttempts = true } = {}) {
    this._ensureOpen();
    const row = this.db.prepare('SELECT * FROM jobs WHERE id = ?').get(id);
    if (!row) return null;
    if (!includeAttempts) {
      return mapJobRow(row);
    }
    const attemptRows = this.db
      .prepare('SELECT * FROM job_attempts WHERE job_id = ? ORDER BY id ASC')
      .all(id);
    return mapJobRow(row, attemptRows.map(mapAttemptRow));
  }

  async listJobs({
    status = null,
    type = null,
    workerId = null,
    idempotencyKey = null,
    limit = 20,
    offset = 0,
    sort = 'created_at_desc'
  } = {}) {
    this._ensureOpen();
    const conditions = [];
    const params = [];

    if (status) {
      conditions.push('status = ?');
      params.push(status);
    }
    if (type) {
      conditions.push('type = ?');
      params.push(type);
    }
    if (workerId) {
      conditions.push('worker_id = ?');
      params.push(workerId);
    }
    if (idempotencyKey) {
      conditions.push('idempotency_key = ?');
      params.push(idempotencyKey);
    }

    const whereSql = conditions.length > 0 ? `WHERE ${conditions.join(' AND ')}` : '';
    const orderSql = sort === 'created_at_asc' ? 'ORDER BY created_at ASC, id ASC' : 'ORDER BY created_at DESC, id DESC';

    const countRow = this.db.prepare(`SELECT COUNT(*) AS total FROM jobs ${whereSql}`).get(...params);
    const total = Number(countRow.total);

    const rows = this.db
      .prepare(`SELECT * FROM jobs ${whereSql} ${orderSql} LIMIT ? OFFSET ?`)
      .all(...params, limit, offset);

    return {
      items: rows.map((r) => mapJobRow(r)),
      pagination: {
        limit,
        offset,
        total,
        hasMore: offset + rows.length < total
      }
    };
  }

  async listDlqJobs({ type = null, limit = 20, offset = 0 } = {}) {
    this._ensureOpen();
    const conditions = [`status = 'dead'`];
    const params = [];
    if (type) {
      conditions.push('type = ?');
      params.push(type);
    }
    const whereSql = `WHERE ${conditions.join(' AND ')}`;
    const total = Number(
      this.db.prepare(`SELECT COUNT(*) AS total FROM jobs ${whereSql}`).get(...params).total
    );
    const rows = this.db
      .prepare(
        `SELECT * FROM jobs ${whereSql} ORDER BY dead_lettered_at DESC, updated_at DESC LIMIT ? OFFSET ?`
      )
      .all(...params, limit, offset);
    return {
      items: rows.map((r) => mapJobRow(r)),
      pagination: {
        limit,
        offset,
        total,
        hasMore: offset + rows.length < total
      }
    };
  }

  async retryDlqJob(id, { resetAttempts = true, maxAttempts = null, delayMs = 0, now = Date.now() } = {}) {
    return this._withImmediateTx((db) => {
      const existing = db.prepare('SELECT * FROM jobs WHERE id = ?').get(id);
      if (!existing) {
        throw new NotFoundError(`Job "${id}" not found`);
      }
      if (existing.status !== 'dead') {
        throw new InvalidStateError(
          `Only dead-lettered jobs can be retried via DLQ endpoint (current status: "${existing.status}")`,
          { jobId: id, status: existing.status }
        );
      }

      const nextMaxAttempts =
        maxAttempts !== null && maxAttempts !== undefined
          ? maxAttempts
          : resetAttempts
            ? Number(existing.max_attempts)
            : Number(existing.max_attempts) + 1;
      const nextAttempts = resetAttempts ? 0 : Number(existing.attempts);
      const nextRunAt = now + Math.max(0, delayMs);

      const updated = db
        .prepare(
          `UPDATE jobs
           SET status = 'pending',
               attempts = ?,
               max_attempts = ?,
               next_run_at = ?,
               worker_id = NULL,
               lease_token = NULL,
               lease_expires_at = NULL,
               last_error = NULL,
               dlq_reason = NULL,
               dead_lettered_at = NULL,
               dlq_retry_count = dlq_retry_count + 1,
               updated_at = ?
           WHERE id = ? AND status = 'dead'
           RETURNING *`
        )
        .get(nextAttempts, nextMaxAttempts, nextRunAt, now, id);

      if (!updated) {
        throw new InvalidStateError(`Job "${id}" could not be retried due to concurrent state change`);
      }

      return mapJobRow(updated);
    });
  }

  _deadLetterExpiredLocked(db, now) {
    const expiredExhausted = db
      .prepare(
        `SELECT id, attempts, max_attempts, worker_id, lease_token, started_at
         FROM jobs
         WHERE status = 'running'
           AND lease_expires_at IS NOT NULL
           AND lease_expires_at <= ?
           AND attempts >= max_attempts`
      )
      .all(now);

    const moved = [];
    for (const row of expiredExhausted) {
      if (row.lease_token) {
        db.prepare(
          `UPDATE job_attempts
           SET outcome = 'lease_expired',
               error = COALESCE(error, 'Worker lease expired after reaching max attempts'),
               duration_ms = CASE WHEN finished_at IS NULL THEN ? - started_at ELSE duration_ms END,
               finished_at = COALESCE(finished_at, ?)
           WHERE lease_token = ? AND outcome = 'claimed'`
        ).run(now, now, row.lease_token);
      }

      db.prepare(
        `UPDATE jobs
         SET status = 'dead',
             worker_id = NULL,
             lease_token = NULL,
             lease_expires_at = NULL,
             next_run_at = NULL,
             last_error = 'Worker lease expired after reaching max attempts',
             dlq_reason = 'lease_expired_max_attempts',
             dead_lettered_at = ?,
             recovery_count = recovery_count + 1,
             updated_at = ?
         WHERE id = ? AND status = 'running' AND lease_token = ?`
      ).run(now, now, row.id, row.lease_token);

      moved.push(row.id);
    }
    return moved;
  }

  async recoverExpiredLeases({ now = Date.now() } = {}) {
    return this._withImmediateTx((db) => {
      const deadLettered = this._deadLetterExpiredLocked(db, now);
      const reclaimable = db
        .prepare(
          `SELECT id, lease_token
           FROM jobs
           WHERE status = 'running'
             AND lease_expires_at IS NOT NULL
             AND lease_expires_at <= ?
             AND attempts < max_attempts`
        )
        .all(now);

      const requeued = [];
      for (const row of reclaimable) {
        if (row.lease_token) {
          db.prepare(
            `UPDATE job_attempts
             SET outcome = 'lease_expired',
                 error = COALESCE(error, 'Worker lease expired; requeued for recovery'),
                 duration_ms = CASE WHEN finished_at IS NULL THEN ? - started_at ELSE duration_ms END,
                 finished_at = COALESCE(finished_at, ?)
             WHERE lease_token = ? AND outcome = 'claimed'`
          ).run(now, now, row.lease_token);
        }

        const res = db
          .prepare(
            `UPDATE jobs
             SET status = 'pending',
                 worker_id = NULL,
                 lease_token = NULL,
                 lease_expires_at = NULL,
                 next_run_at = ?,
                 recovery_count = recovery_count + 1,
                 updated_at = ?
             WHERE id = ? AND status = 'running' AND lease_token = ?`
          )
          .run(now, now, row.id, row.lease_token);

        if (res.changes > 0) {
          requeued.push(row.id);
        }
      }

      return { requeued, deadLettered };
    });
  }

  async claimNextJob({ workerId, leaseDurationMs, now = Date.now() }) {
    return this._withImmediateTx((db) => {
      // First dead-letter any jobs whose lease expired on their final attempt (poison-pill guard).
      this._deadLetterExpiredLocked(db, now);

      // Select one eligible job: prioritize expired-lease recovery, then earliest ready job.
      const candidate = db
        .prepare(
          `SELECT id, status, lease_token, attempts, started_at
           FROM jobs
           WHERE (status = 'running' AND lease_expires_at IS NOT NULL AND lease_expires_at <= ? AND attempts < max_attempts)
              OR (status = 'pending' AND (next_run_at IS NULL OR next_run_at <= ?))
           ORDER BY
             CASE WHEN status = 'running' THEN 0 ELSE 1 END ASC,
             COALESCE(next_run_at, lease_expires_at, created_at) ASC,
             created_at ASC
           LIMIT 1`
        )
        .get(now, now);

      if (!candidate) return null;

      const recovered = candidate.status === 'running';
      const newLeaseToken = `lease_${crypto.randomUUID()}`;
      const leaseExpiresAt = now + leaseDurationMs;

      if (recovered && candidate.lease_token) {
        db.prepare(
          `UPDATE job_attempts
           SET outcome = 'lease_expired',
               error = COALESCE(error, 'Worker lease expired; reclaimed by another worker'),
               duration_ms = CASE WHEN finished_at IS NULL THEN ? - started_at ELSE duration_ms END,
               finished_at = COALESCE(finished_at, ?)
           WHERE lease_token = ? AND outcome = 'claimed'`
        ).run(now, now, candidate.lease_token);
      }

      const updated = db
        .prepare(
          `UPDATE jobs
           SET status = 'running',
               attempts = attempts + 1,
               recovery_count = recovery_count + ?,
               worker_id = ?,
               lease_token = ?,
               lease_expires_at = ?,
               started_at = COALESCE(started_at, ?),
               updated_at = ?
           WHERE id = ?
             AND (
               (status = 'pending' AND ?)
               OR (status = 'running' AND lease_token = ? AND ?)
             )
           RETURNING *`
        )
        .get(
          recovered ? 1 : 0,
          workerId,
          newLeaseToken,
          leaseExpiresAt,
          now,
          now,
          candidate.id,
          recovered ? 0 : 1,
          candidate.lease_token ?? '',
          recovered ? 1 : 0
        );

      if (!updated) return null;

      db.prepare(
        `INSERT INTO job_attempts (
          job_id, attempt_number, worker_id, lease_token, outcome,
          recovered_from_expiry, started_at
        ) VALUES (?, ?, ?, ?, 'claimed', ?, ?)`
      ).run(
        updated.id,
        Number(updated.attempts),
        workerId,
        newLeaseToken,
        recovered ? 1 : 0,
        now
      );

      return {
        job: mapJobRow(updated),
        leaseToken: newLeaseToken,
        recovered
      };
    });
  }

  async heartbeatJob({ jobId, workerId, leaseToken, leaseDurationMs, now = Date.now() }) {
    return this._withImmediateTx((db) => {
      const nextExpiry = now + leaseDurationMs;
      const res = db
        .prepare(
          `UPDATE jobs
           SET lease_expires_at = ?, updated_at = ?
           WHERE id = ? AND status = 'running' AND worker_id = ? AND lease_token = ?`
        )
        .run(nextExpiry, now, jobId, workerId, leaseToken);
      if (res.changes === 0) {
        return false;
      }
      return true;
    });
  }

  async completeJob({ jobId, workerId, leaseToken, result, durationMs = 0, now = Date.now() }) {
    return this._withImmediateTx((db) => {
      const updated = db
        .prepare(
          `UPDATE jobs
           SET status = 'completed',
               result_json = ?,
               last_error = NULL,
               dlq_reason = NULL,
               worker_id = ?,
               lease_token = NULL,
               lease_expires_at = NULL,
               next_run_at = NULL,
               completed_at = ?,
               updated_at = ?
           WHERE id = ? AND status = 'running' AND worker_id = ? AND lease_token = ?
           RETURNING *`
        )
        .get(JSON.stringify(result ?? null), workerId, now, now, jobId, workerId, leaseToken);

      if (!updated) {
        throw new LeaseLostError(jobId, workerId);
      }

      db.prepare(
        `UPDATE job_attempts
         SET outcome = 'completed', duration_ms = ?, finished_at = ?
         WHERE lease_token = ?`
      ).run(Math.max(0, Math.round(durationMs)), now, leaseToken);

      db.prepare(
        `UPDATE workers
         SET jobs_completed = jobs_completed + 1, last_heartbeat_at = ?
         WHERE worker_id = ?`
      ).run(now, workerId);

      return mapJobRow(updated);
    });
  }

  async failJob({
    jobId,
    workerId,
    leaseToken,
    error,
    durationMs = 0,
    retryable = true,
    jitterRatio = this.backoffJitterRatio,
    now = Date.now()
  }) {
    const errorMessage = error instanceof Error ? error.message : String(error || 'Unknown job error');

    return this._withImmediateTx((db) => {
      const current = db
        .prepare(
          `SELECT * FROM jobs
           WHERE id = ? AND status = 'running' AND worker_id = ? AND lease_token = ?`
        )
        .get(jobId, workerId, leaseToken);

      if (!current) {
        throw new LeaseLostError(jobId, workerId);
      }

      const attempts = Number(current.attempts);
      const maxAttempts = Number(current.max_attempts);
      const exhausted = !retryable || attempts >= maxAttempts;

      let updated;
      let retryDelayMs = null;

      if (exhausted) {
        const dlqReason = !retryable ? 'non_retryable_error' : 'max_attempts_exceeded';
        updated = db
          .prepare(
            `UPDATE jobs
             SET status = 'dead',
                 last_error = ?,
                 dlq_reason = ?,
                 dead_lettered_at = ?,
                 worker_id = NULL,
                 lease_token = NULL,
                 lease_expires_at = NULL,
                 next_run_at = NULL,
                 updated_at = ?
             WHERE id = ? AND status = 'running' AND worker_id = ? AND lease_token = ?
             RETURNING *`
          )
          .get(errorMessage, dlqReason, now, now, jobId, workerId, leaseToken);
      } else {
        retryDelayMs = computeBackoffDelayMs({
          attempt: attempts,
          baseMs: Number(current.backoff_base_ms),
          maxMs: Number(current.backoff_max_ms),
          jitterRatio
        });
        const nextRunAt = now + retryDelayMs;
        updated = db
          .prepare(
            `UPDATE jobs
             SET status = 'pending',
                 last_error = ?,
                 worker_id = NULL,
                 lease_token = NULL,
                 lease_expires_at = NULL,
                 next_run_at = ?,
                 updated_at = ?
             WHERE id = ? AND status = 'running' AND worker_id = ? AND lease_token = ?
             RETURNING *`
          )
          .get(errorMessage, nextRunAt, now, jobId, workerId, leaseToken);
      }

      db.prepare(
        `UPDATE job_attempts
         SET outcome = 'failed', error = ?, duration_ms = ?, finished_at = ?
         WHERE lease_token = ?`
      ).run(errorMessage, Math.max(0, Math.round(durationMs)), now, leaseToken);

      db.prepare(
        `UPDATE workers
         SET jobs_failed = jobs_failed + 1, last_heartbeat_at = ?
         WHERE worker_id = ?`
      ).run(now, workerId);

      return {
        job: mapJobRow(updated),
        deadLettered: exhausted,
        retryDelayMs
      };
    });
  }

  async releaseJob({
    jobId,
    workerId,
    leaseToken,
    reason = 'graceful_shutdown',
    durationMs = 0,
    refundAttempt = true,
    now = Date.now()
  }) {
    return this._withImmediateTx((db) => {
      const updated = db
        .prepare(
          `UPDATE jobs
           SET status = 'pending',
               attempts = CASE WHEN ? THEN MAX(0, attempts - 1) ELSE attempts END,
               worker_id = NULL,
               lease_token = NULL,
               lease_expires_at = NULL,
               next_run_at = ?,
               updated_at = ?
           WHERE id = ? AND status = 'running' AND worker_id = ? AND lease_token = ?
           RETURNING *`
        )
        .get(refundAttempt ? 1 : 0, now, now, jobId, workerId, leaseToken);

      if (!updated) {
        return null;
      }

      db.prepare(
        `UPDATE job_attempts
         SET outcome = 'released', error = ?, duration_ms = ?, finished_at = ?
         WHERE lease_token = ?`
      ).run(reason, Math.max(0, Math.round(durationMs)), now, leaseToken);

      db.prepare(
        `UPDATE workers
         SET jobs_released = jobs_released + 1, last_heartbeat_at = ?
         WHERE worker_id = ?`
      ).run(now, workerId);

      return mapJobRow(updated);
    });
  }

  async recordIdempotentEffect({
    jobId,
    effectKey,
    effectValue,
    workerId,
    attempt,
    now = Date.now()
  }) {
    return this._withImmediateTx((db) => {
      const existing = db
        .prepare('SELECT * FROM handler_effects WHERE job_id = ? AND effect_key = ?')
        .get(jobId, effectKey);

      if (existing) {
        const updated = db
          .prepare(
            `UPDATE handler_effects
             SET invocation_count = invocation_count + 1,
                 last_invoked_at = ?
             WHERE id = ?
             RETURNING *`
          )
          .get(now, existing.id);

        return {
          applied: false,
          duplicate: true,
          invocationCount: Number(updated.invocation_count),
          appliedByWorkerId: updated.applied_by_worker_id,
          appliedAttempt: Number(updated.applied_attempt),
          storedValue: safeJsonParse(updated.effect_value_json, null),
          firstAppliedAt: toIso(updated.first_applied_at),
          lastInvokedAt: toIso(updated.last_invoked_at)
        };
      }

      const inserted = db
        .prepare(
          `INSERT INTO handler_effects (
            job_id, effect_key, effect_value_json, invocation_count,
            applied_by_worker_id, applied_attempt, first_applied_at, last_invoked_at
          ) VALUES (?, ?, ?, 1, ?, ?, ?, ?)
          RETURNING *`
        )
        .get(jobId, effectKey, JSON.stringify(effectValue ?? null), workerId, attempt, now, now);

      return {
        applied: true,
        duplicate: false,
        invocationCount: Number(inserted.invocation_count),
        appliedByWorkerId: inserted.applied_by_worker_id,
        appliedAttempt: Number(inserted.applied_attempt),
        storedValue: safeJsonParse(inserted.effect_value_json, null),
        firstAppliedAt: toIso(inserted.first_applied_at),
        lastInvokedAt: toIso(inserted.last_invoked_at)
      };
    });
  }

  async registerWorker({ workerId, pid = process.pid, hostname = '', concurrency = 1, now = Date.now() }) {
    return this._withImmediateTx((db) => {
      db.prepare(
        `INSERT INTO workers (
          worker_id, pid, hostname, concurrency, status,
          jobs_completed, jobs_failed, jobs_released,
          last_heartbeat_at, started_at, stopped_at
        ) VALUES (?, ?, ?, ?, 'active', 0, 0, 0, ?, ?, NULL)
        ON CONFLICT(worker_id) DO UPDATE SET
          pid = excluded.pid,
          hostname = excluded.hostname,
          concurrency = excluded.concurrency,
          status = 'active',
          last_heartbeat_at = excluded.last_heartbeat_at,
          started_at = excluded.started_at,
          stopped_at = NULL`
      ).run(workerId, pid, hostname, concurrency, now, now);
    });
  }

  async heartbeatWorker({ workerId, status = 'active', now = Date.now() }) {
    return this._withImmediateTx((db) => {
      db.prepare(
        `UPDATE workers
         SET status = ?, last_heartbeat_at = ?
         WHERE worker_id = ?`
      ).run(status, now, workerId);
    });
  }

  async markWorkerStopped({ workerId, now = Date.now() }) {
    return this._withImmediateTx((db) => {
      db.prepare(
        `UPDATE workers
         SET status = 'stopped', last_heartbeat_at = ?, stopped_at = ?
         WHERE worker_id = ?`
      ).run(now, now, workerId);
    });
  }

  async listWorkers({ staleMs = 15_000, now = Date.now() } = {}) {
    this._ensureOpen();
    const rows = this.db
      .prepare('SELECT * FROM workers ORDER BY started_at DESC, worker_id ASC')
      .all();
    return rows.map((row) => mapWorkerRow(row, staleMs, now));
  }

  async getMetrics({ windowSeconds = 60, staleMs = 15_000, now = Date.now() } = {}) {
    this._ensureOpen();
    const windowStart = now - windowSeconds * 1000;

    const statusRows = this.db
      .prepare('SELECT status, COUNT(*) AS count FROM jobs GROUP BY status')
      .all();
    const countsByStatus = { pending: 0, running: 0, completed: 0, dead: 0 };
    for (const row of statusRows) {
      countsByStatus[row.status] = Number(row.count);
    }

    const readyNow = Number(
      this.db
        .prepare(
          `SELECT COUNT(*) AS c FROM jobs WHERE status = 'pending' AND (next_run_at IS NULL OR next_run_at <= ?)`
        )
        .get(now).c
    );
    const scheduledFuture = Math.max(0, countsByStatus.pending - readyNow);
    const expiredLeasesPendingRecovery = Number(
      this.db
        .prepare(
          `SELECT COUNT(*) AS c FROM jobs WHERE status = 'running' AND lease_expires_at IS NOT NULL AND lease_expires_at <= ?`
        )
        .get(now).c
    );
    const oldestPendingRow = this.db
      .prepare(`SELECT MIN(created_at) AS oldest FROM jobs WHERE status = 'pending'`)
      .get();
    const oldestPendingAgeMs =
      oldestPendingRow?.oldest !== null && oldestPendingRow?.oldest !== undefined
        ? Math.max(0, now - Number(oldestPendingRow.oldest))
        : 0;

    const totalJobs =
      countsByStatus.pending +
      countsByStatus.running +
      countsByStatus.completed +
      countsByStatus.dead;

    const completedInWindow = Number(
      this.db
        .prepare(
          `SELECT COUNT(*) AS c FROM jobs WHERE status = 'completed' AND completed_at >= ? AND completed_at <= ?`
        )
        .get(windowStart, now).c
    );
    const deadLetteredInWindow = Number(
      this.db
        .prepare(
          `SELECT COUNT(*) AS c FROM jobs WHERE status = 'dead' AND dead_lettered_at >= ? AND dead_lettered_at <= ?`
        )
        .get(windowStart, now).c
    );
    const failedAttemptsInWindow = Number(
      this.db
        .prepare(
          `SELECT COUNT(*) AS c FROM job_attempts WHERE outcome = 'failed' AND finished_at >= ? AND finished_at <= ?`
        )
        .get(windowStart, now).c
    );

    const terminalJobs = countsByStatus.completed + countsByStatus.dead;

    const attemptStatsRows = this.db
      .prepare('SELECT outcome, COUNT(*) AS count FROM job_attempts GROUP BY outcome')
      .all();
    const attemptsByOutcome = {
      claimed: 0,
      completed: 0,
      failed: 0,
      released: 0,
      lease_expired: 0,
      dead_lettered: 0
    };
    for (const row of attemptStatsRows) {
      attemptsByOutcome[row.outcome] = Number(row.count);
    }

    const finalizedAttempts =
      attemptsByOutcome.completed +
      attemptsByOutcome.failed +
      attemptsByOutcome.lease_expired +
      attemptsByOutcome.dead_lettered;

    const retrySummary = this.db
      .prepare(
        `SELECT
          SUM(CASE WHEN attempts >= 1 THEN 1 ELSE 0 END) AS started_jobs,
          SUM(CASE WHEN attempts > 1 OR recovery_count > 0 THEN 1 ELSE 0 END) AS retried_jobs,
          SUM(CASE WHEN attempts > 1 THEN attempts - 1 ELSE 0 END) AS extra_attempts,
          SUM(recovery_count) AS total_recoveries
         FROM jobs`
      )
      .get();

    const startedJobs = Number(retrySummary?.started_jobs || 0);
    const retriedJobs = Number(retrySummary?.retried_jobs || 0);
    const totalExtraAttempts = Number(retrySummary?.extra_attempts || 0);
    const leaseExpiredRecoveries = Number(retrySummary?.total_recoveries || 0);

    const effectSummary = this.db
      .prepare(
        `SELECT
          COUNT(*) AS unique_effects,
          COALESCE(SUM(invocation_count), 0) AS total_invocations,
          COALESCE(SUM(CASE WHEN invocation_count > 1 THEN invocation_count - 1 ELSE 0 END), 0) AS deduplicated_duplicates
         FROM handler_effects`
      )
      .get();

    const workers = await this.listWorkers({ staleMs, now });
    const workerSummary = {
      total: workers.length,
      active: workers.filter((w) => w.status === 'active').length,
      draining: workers.filter((w) => w.status === 'draining').length,
      stopped: workers.filter((w) => w.status === 'stopped').length,
      stale: workers.filter((w) => w.stale).length,
      healthy: workers.filter((w) => w.healthy).length,
      staleThresholdMs: staleMs,
      items: workers
    };

    const windowMinutes = windowSeconds / 60;
    const completedPerMinute = Number((completedInWindow / windowMinutes).toFixed(2));

    return {
      timestamp: toIso(now),
      storage: { driver: this.driver, path: this.dbPath },
      window: {
        seconds: windowSeconds,
        start: toIso(windowStart),
        end: toIso(now)
      },
      throughput: {
        completedInWindow,
        completedPerMinute,
        deadLetteredInWindow,
        failedAttemptsInWindow
      },
      rates: {
        failureRate: rateObj(countsByStatus.dead, terminalJobs, 'dead_jobs / (completed_jobs + dead_jobs)'),
        attemptFailureRate: rateObj(
          attemptsByOutcome.failed + attemptsByOutcome.lease_expired,
          finalizedAttempts,
          '(failed_attempts + lease_expired_attempts) / finalized_attempts'
        ),
        retryRate: rateObj(
          retriedJobs,
          startedJobs,
          'jobs_with_attempts_gt_1_or_recovery / jobs_started'
        )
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
        total: totalJobs,
        oldestPendingAgeMs
      },
      countsByStatus,
      attemptsByOutcome,
      duplicates: {
        jobsWithMultipleAttempts: retriedJobs,
        totalExtraAttempts,
        leaseExpiredRecoveries,
        uniqueIdempotentEffects: Number(effectSummary?.unique_effects || 0),
        totalIdempotentEffectInvocations: Number(effectSummary?.total_invocations || 0),
        deduplicatedDuplicateInvocations: Number(effectSummary?.deduplicated_duplicates || 0)
      },
      workers: workerSummary
    };
  }
}
