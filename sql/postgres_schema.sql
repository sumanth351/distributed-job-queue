-- Durable PostgreSQL schema for the Distributed Job Queue & Worker System.
-- Supports multi-host concurrent claiming with FOR UPDATE SKIP LOCKED.

CREATE TABLE IF NOT EXISTS jobs (
  id TEXT PRIMARY KEY,
  idempotency_key TEXT UNIQUE,
  request_hash TEXT,
  type TEXT NOT NULL,
  payload_json JSONB NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'completed', 'dead')),
  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 3,
  recovery_count INTEGER NOT NULL DEFAULT 0,
  backoff_base_ms INTEGER NOT NULL DEFAULT 500,
  backoff_max_ms INTEGER NOT NULL DEFAULT 30000,
  next_run_at BIGINT,
  worker_id TEXT,
  lease_token TEXT,
  lease_expires_at BIGINT,
  result_json JSONB,
  last_error TEXT,
  dlq_reason TEXT,
  dead_lettered_at BIGINT,
  dlq_retry_count INTEGER NOT NULL DEFAULT 0,
  created_at BIGINT NOT NULL,
  updated_at BIGINT NOT NULL,
  started_at BIGINT,
  completed_at BIGINT
);

CREATE INDEX IF NOT EXISTS idx_jobs_claim_pending
  ON jobs (next_run_at, created_at)
  WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS idx_jobs_claim_expired_lease
  ON jobs (lease_expires_at)
  WHERE status = 'running';

CREATE INDEX IF NOT EXISTS idx_jobs_status_created
  ON jobs (status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_jobs_completed_at
  ON jobs (completed_at)
  WHERE status = 'completed';

CREATE INDEX IF NOT EXISTS idx_jobs_dead_lettered_at
  ON jobs (dead_lettered_at DESC)
  WHERE status = 'dead';

CREATE TABLE IF NOT EXISTS job_attempts (
  id BIGSERIAL PRIMARY KEY,
  job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  attempt_number INTEGER NOT NULL,
  worker_id TEXT NOT NULL,
  lease_token TEXT NOT NULL UNIQUE,
  outcome TEXT NOT NULL CHECK (outcome IN ('claimed', 'completed', 'failed', 'released', 'lease_expired', 'dead_lettered')),
  error TEXT,
  duration_ms INTEGER,
  recovered_from_expiry BOOLEAN NOT NULL DEFAULT FALSE,
  started_at BIGINT NOT NULL,
  finished_at BIGINT
);

CREATE INDEX IF NOT EXISTS idx_attempts_job_id
  ON job_attempts (job_id, id ASC);

CREATE INDEX IF NOT EXISTS idx_attempts_outcome_finished
  ON job_attempts (outcome, finished_at);

CREATE TABLE IF NOT EXISTS workers (
  worker_id TEXT PRIMARY KEY,
  pid INTEGER,
  hostname TEXT,
  concurrency INTEGER NOT NULL DEFAULT 1,
  status TEXT NOT NULL CHECK (status IN ('active', 'draining', 'stopped')),
  jobs_completed INTEGER NOT NULL DEFAULT 0,
  jobs_failed INTEGER NOT NULL DEFAULT 0,
  jobs_released INTEGER NOT NULL DEFAULT 0,
  last_heartbeat_at BIGINT NOT NULL,
  started_at BIGINT NOT NULL,
  stopped_at BIGINT
);

CREATE TABLE IF NOT EXISTS handler_effects (
  id BIGSERIAL PRIMARY KEY,
  job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  effect_key TEXT NOT NULL,
  effect_value_json JSONB NOT NULL,
  invocation_count INTEGER NOT NULL DEFAULT 1,
  applied_by_worker_id TEXT NOT NULL,
  applied_attempt INTEGER NOT NULL,
  first_applied_at BIGINT NOT NULL,
  last_invoked_at BIGINT NOT NULL,
  UNIQUE (job_id, effect_key)
);
