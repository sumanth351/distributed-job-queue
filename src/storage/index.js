import { SqliteJobStore } from './sqliteStore.js';
import { PostgresJobStore } from './postgresStore.js';

export function createJobStore(config) {
  if (config.storageDriver === 'sqlite') {
    return new SqliteJobStore({
      dbPath: config.sqlitePath,
      busyTimeoutMs: config.sqliteBusyTimeoutMs,
      defaultMaxAttempts: config.defaultMaxAttempts,
      backoffBaseMs: config.backoffBaseMs,
      backoffMaxMs: config.backoffMaxMs,
      backoffJitterRatio: config.backoffJitterRatio
    });
  }
  if (config.storageDriver === 'postgres') {
    return new PostgresJobStore({
      connectionString: config.databaseUrl,
      ssl: config.databaseSsl,
      defaultMaxAttempts: config.defaultMaxAttempts,
      backoffBaseMs: config.backoffBaseMs,
      backoffMaxMs: config.backoffMaxMs,
      backoffJitterRatio: config.backoffJitterRatio
    });
  }
  throw new Error(`Unsupported storage driver: ${config.storageDriver}`);
}
