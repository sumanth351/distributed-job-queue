import { loadConfig } from '../config.js';
import { createLogger } from '../logger.js';
import { createJobStore } from '../storage/index.js';
import { createApiServer } from './server.js';

async function main() {
  const config = loadConfig();
  const logger = createLogger({
    service: 'api',
    level: config.logLevel
  });

  const store = createJobStore(config);
  await store.init();

  const server = createApiServer({ store, config, logger });

  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(config.apiPort, config.apiHost, resolve);
  });

  const addr = server.address();
  logger.info('API server listening', {
    host: addr.address,
    port: addr.port,
    storageDriver: store.driver,
    sqlitePath: config.storageDriver === 'sqlite' ? config.sqlitePath : undefined
  });

  let shuttingDown = false;
  async function handleSignal(signal) {
    if (shuttingDown) return;
    shuttingDown = true;
    logger.info('API server shutting down', { signal });
    server.close(async () => {
      await store.close().catch(() => {});
      process.exit(0);
    });
    setTimeout(() => process.exit(1), 5000).unref?.();
  }

  process.on('SIGINT', () => handleSignal('SIGINT'));
  process.on('SIGTERM', () => handleSignal('SIGTERM'));
  process.on('message', (msg) => {
    if (msg && msg.type === 'shutdown') {
      handleSignal('IPC_SHUTDOWN');
    }
  });
}

main().catch((err) => {
  console.error(JSON.stringify({ level: 'error', service: 'api', msg: 'Fatal API error', error: err.message }));
  process.exit(1);
});
