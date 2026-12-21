import { spawn } from 'node:child_process';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { loadConfig } from '../src/config.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const ROOT = path.resolve(__dirname, '..');

const config = loadConfig();
const workerCount = config.workerCount;
const children = [];

function spawnProcess(name, scriptPath, extraEnv = {}) {
  const child = spawn(process.execPath, [scriptPath], {
    cwd: ROOT,
    env: { ...process.env, ...extraEnv },
    stdio: ['ignore', 'inherit', 'inherit', 'ipc']
  });
  child.on('exit', (code, signal) => {
    console.log(
      JSON.stringify({
        timestamp: new Date().toISOString(),
        level: 'info',
        service: 'cluster',
        msg: 'Child process exited',
        name,
        pid: child.pid,
        code,
        signal
      })
    );
  });
  children.push(child);
  return child;
}

console.log(
  JSON.stringify({
    timestamp: new Date().toISOString(),
    level: 'info',
    service: 'cluster',
    msg: 'Starting local cluster',
    storageDriver: config.storageDriver,
    apiUrl: `http://${config.apiHost}:${config.apiPort}`,
    workerCount,
    workerConcurrency: config.workerConcurrency
  })
);

spawnProcess('api', path.join(ROOT, 'src/api/main.js'));

for (let i = 1; i <= workerCount; i++) {
  spawnProcess(`worker-${i}`, path.join(ROOT, 'src/worker/main.js'), {
    WORKER_ID: `worker-${i}`
  });
}

let stopping = false;
function shutdown(signal) {
  if (stopping) return;
  stopping = true;
  console.log(
    JSON.stringify({
      timestamp: new Date().toISOString(),
      level: 'info',
      service: 'cluster',
      msg: 'Stopping cluster',
      signal
    })
  );
  for (const child of children) {
    if (child.exitCode === null) {
      if (child.connected) {
        child.send({ type: 'shutdown' });
      } else {
        child.kill(signal);
      }
    }
  }
  const waitExits = Promise.all(
    children.map((child) =>
      child.exitCode !== null ? Promise.resolve() : new Promise((r) => child.once('exit', r))
    )
  );
  const timeoutMs = config.shutdownTimeoutMs + 2_000;
  const timer = setTimeout(() => {
    for (const child of children) {
      if (child.exitCode === null) {
        child.kill('SIGKILL');
      }
    }
    process.exit(0);
  }, timeoutMs);
  timer.unref?.();
  waitExits.then(() => {
    clearTimeout(timer);
    process.exit(0);
  });
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
