import { loadConfig } from '../config.js';
import { createLogger } from '../logger.js';
import { createJobStore } from '../storage/index.js';
import { WorkerRuntime } from './runtime.js';

async function main() {
  const config = loadConfig();
  const logger = createLogger({
    service: 'worker',
    level: config.logLevel,
    baseFields: { workerId: config.workerId }
  });

  const store = createJobStore(config);
  await store.init();

  const worker = new WorkerRuntime({
    store,
    workerId: config.workerId,
    concurrency: config.workerConcurrency,
    pollIntervalMs: config.workerPollIntervalMs,
    leaseDurationMs: config.leaseDurationMs,
    heartbeatIntervalMs: config.heartbeatIntervalMs,
    shutdownTimeoutMs: config.shutdownTimeoutMs,
    logger
  });

  let shuttingDown = false;
  async function handleSignal(signal) {
    if (shuttingDown) return;
    shuttingDown = true;
    logger.info('Received shutdown signal', { signal });
    try {
      await worker.stop();
      await store.close();
      process.exit(0);
    } catch (err) {
      logger.error('Error during worker shutdown', { error: err });
      process.exit(1);
    }
  }

  process.on('SIGINT', () => handleSignal('SIGINT'));
  process.on('SIGTERM', () => handleSignal('SIGTERM'));
  process.on('message', (msg) => {
    if (msg && msg.type === 'shutdown') {
      handleSignal('IPC_SHUTDOWN');
    }
  });

  await worker.start();
}

main().catch((err) => {
  console.error(JSON.stringify({ level: 'error', service: 'worker', msg: 'Fatal worker error', error: err.message }));
  process.exit(1);
});
