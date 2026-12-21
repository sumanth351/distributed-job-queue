import os from 'node:os';
import path from 'node:path';

function parseIntEnv(env, key, fallback, { min = 0, max = Number.MAX_SAFE_INTEGER } = {}) {
  const raw = env[key];
  if (raw === undefined || raw === '') return fallback;
  const value = Number.parseInt(raw, 10);
  if (!Number.isFinite(value) || value < min || value > max) {
    throw new Error(`Invalid integer config ${key}="${raw}" (expected ${min}..${max})`);
  }
  return value;
}

function parseFloatEnv(env, key, fallback, { min = 0, max = 1 } = {}) {
  const raw = env[key];
  if (raw === undefined || raw === '') return fallback;
  const value = Number.parseFloat(raw);
  if (!Number.isFinite(value) || value < min || value > max) {
    throw new Error(`Invalid float config ${key}="${raw}" (expected ${min}..${max})`);
  }
  return value;
}

export function loadConfig(env = process.env) {
  const storageDriver = (env.STORAGE_DRIVER || 'sqlite').toLowerCase();
  if (storageDriver !== 'sqlite' && storageDriver !== 'postgres') {
    throw new Error(`Unsupported STORAGE_DRIVER="${storageDriver}" (expected "sqlite" or "postgres")`);
  }

  const leaseDurationMs = parseIntEnv(env, 'LEASE_DURATION_MS', 10_000, { min: 200, max: 3_600_000 });
  const defaultHeartbeat = Math.max(100, Math.floor(leaseDurationMs / 3));
  const heartbeatIntervalMs = parseIntEnv(env, 'HEARTBEAT_INTERVAL_MS', defaultHeartbeat, {
    min: 50,
    max: Math.max(50, leaseDurationMs - 50)
  });

  const defaultStaleMs = Math.max(leaseDurationMs * 1.5, 15_000);
  const workerStaleMs = parseIntEnv(env, 'WORKER_STALE_MS', Math.round(defaultStaleMs), {
    min: 500,
    max: 3_600_000
  });

  const sqlitePathRaw = env.SQLITE_PATH || './data/queue.sqlite';
  const sqlitePath = sqlitePathRaw === ':memory:' ? ':memory:' : path.resolve(sqlitePathRaw);

  const workerId = env.WORKER_ID || `worker-${os.hostname()}-${process.pid}`;

  const logLevel = (env.LOG_LEVEL || 'info').toLowerCase();
  const allowedLevels = new Set(['debug', 'info', 'warn', 'error', 'silent']);
  if (!allowedLevels.has(logLevel)) {
    throw new Error(`Unsupported LOG_LEVEL="${logLevel}"`);
  }

  const databaseSslRaw = (env.DATABASE_SSL || '').toLowerCase();
  const databaseSsl = databaseSslRaw === 'true' || databaseSslRaw === '1' || databaseSslRaw === 'require';

  const portEnv = env.API_PORT !== undefined && env.API_PORT !== '' ? env.API_PORT : env.PORT;
  const apiPort =
    portEnv === undefined || portEnv === ''
      ? 3000
      : parseIntEnv({ PORT_VALUE: portEnv }, 'PORT_VALUE', 3000, { min: 0, max: 65_535 });

  return {
    storageDriver,
    sqlitePath,
    sqliteBusyTimeoutMs: parseIntEnv(env, 'SQLITE_BUSY_TIMEOUT_MS', 5_000, { min: 100, max: 120_000 }),
    databaseUrl: env.DATABASE_URL || 'postgres://queue:queue@localhost:5432/jobqueue',
    databaseSsl,
    apiHost: env.API_HOST || '127.0.0.1',
    apiPort,
    maxBodyBytes: parseIntEnv(env, 'MAX_BODY_BYTES', 1_048_576, { min: 1024, max: 10_485_760 }),
    defaultMaxAttempts: parseIntEnv(env, 'DEFAULT_MAX_ATTEMPTS', 3, { min: 1, max: 100 }),
    maxAllowedAttempts: parseIntEnv(env, 'MAX_ALLOWED_ATTEMPTS', 20, { min: 1, max: 100 }),
    backoffBaseMs: parseIntEnv(env, 'BACKOFF_BASE_MS', 500, { min: 10, max: 600_000 }),
    backoffMaxMs: parseIntEnv(env, 'BACKOFF_MAX_MS', 30_000, { min: 10, max: 3_600_000 }),
    backoffJitterRatio: parseFloatEnv(env, 'BACKOFF_JITTER_RATIO', 0, { min: 0, max: 1 }),
    leaseDurationMs,
    heartbeatIntervalMs,
    workerId,
    workerConcurrency: parseIntEnv(env, 'WORKER_CONCURRENCY', 2, { min: 1, max: 64 }),
    workerPollIntervalMs: parseIntEnv(env, 'WORKER_POLL_INTERVAL_MS', 150, { min: 10, max: 30_000 }),
    shutdownTimeoutMs: parseIntEnv(env, 'SHUTDOWN_TIMEOUT_MS', 5_000, { min: 100, max: 300_000 }),
    workerStaleMs,
    workerCount: parseIntEnv(env, 'WORKER_COUNT', 3, { min: 1, max: 32 }),
    logLevel
  };
}
