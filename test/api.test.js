import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { afterEach, beforeEach, describe, it } from 'node:test';
import { createApiServer } from '../src/api/server.js';
import { loadConfig } from '../src/config.js';
import { createLogger } from '../src/logger.js';
import { SqliteJobStore } from '../src/storage/sqliteStore.js';
import { WorkerRuntime } from '../src/worker/runtime.js';

const silentLogger = createLogger({ service: 'api-test', level: 'silent' });

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

describe('REST API integration tests', () => {
  let tempDir;
  let store;
  let server;
  let baseUrl;
  let config;

  beforeEach(async () => {
    tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'djq-api-'));
    config = loadConfig({
      STORAGE_DRIVER: 'sqlite',
      SQLITE_PATH: path.join(tempDir, 'queue.sqlite'),
      API_HOST: '127.0.0.1',
      API_PORT: '0',
      DEFAULT_MAX_ATTEMPTS: '2',
      BACKOFF_BASE_MS: '50',
      BACKOFF_MAX_MS: '500',
      LOG_LEVEL: 'silent'
    });
    store = new SqliteJobStore({
      dbPath: config.sqlitePath,
      defaultMaxAttempts: config.defaultMaxAttempts,
      backoffBaseMs: config.backoffBaseMs,
      backoffMaxMs: config.backoffMaxMs
    });
    await store.init();
    server = createApiServer({ store, config, logger: silentLogger });
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    const addr = server.address();
    baseUrl = `http://127.0.0.1:${addr.port}`;
  });

  afterEach(async () => {
    await new Promise((resolve) => server.close(resolve));
    await store.close();
    fs.rmSync(tempDir, { recursive: true, force: true });
  });

  it('reports health status 200 when store is reachable and 503 when closed', async () => {
    const okRes = await fetch(`${baseUrl}/health`);
    assert.equal(okRes.status, 200);
    const okBody = await okRes.json();
    assert.equal(okBody.status, 'ok');
    assert.equal(okBody.storage.reachable, true);
    assert.equal(okBody.storage.driver, 'sqlite');

    await store.close();
    const badRes = await fetch(`${baseUrl}/health`);
    assert.equal(badRes.status, 503);
    const badBody = await badRes.json();
    assert.equal(badBody.status, 'degraded');
    assert.equal(badBody.storage.reachable, false);
  });

  it('validates invalid requests, unknown routes, and missing job IDs', async () => {
    // Unknown job type
    const badType = await fetch(`${baseUrl}/v1/jobs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ type: 'nonexistent', payload: {} })
    });
    assert.equal(badType.status, 400);
    assert.equal((await badType.json()).error.code, 'VALIDATION_ERROR');

    // Invalid payload for text_transform
    const badPayload = await fetch(`${baseUrl}/v1/jobs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ type: 'text_transform', payload: { text: '' } })
    });
    assert.equal(badPayload.status, 400);

    // Malformed JSON
    const badJson = await fetch(`${baseUrl}/v1/jobs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: '{not-json'
    });
    assert.equal(badJson.status, 400);

    // Missing job ID
    const missing = await fetch(`${baseUrl}/v1/jobs/job_does_not_exist`);
    assert.equal(missing.status, 404);
    assert.equal((await missing.json()).error.code, 'NOT_FOUND');

    // Header vs body idempotency key mismatch
    const mismatch = await fetch(`${baseUrl}/v1/jobs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'Idempotency-Key': 'key-a' },
      body: JSON.stringify({
        type: 'text_transform',
        payload: { text: 'abc' },
        idempotencyKey: 'key-b'
      })
    });
    assert.equal(mismatch.status, 400);

    // Method not allowed
    const badMethod = await fetch(`${baseUrl}/health`, { method: 'POST' });
    assert.equal(badMethod.status, 405);

    // Malformed percent-encoding in job ID path param -> 400 (not 500)
    const badEncoding = await fetch(`${baseUrl}/v1/jobs/%E0%A4%A`);
    assert.equal(badEncoding.status, 400);
    assert.equal((await badEncoding.json()).error.code, 'VALIDATION_ERROR');
  });

  it('handles job submission, idempotency replay (200), conflict (409), listing, and pagination', async () => {
    const r1 = await fetch(`${baseUrl}/v1/jobs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'Idempotency-Key': 'api-idem-1' },
      body: JSON.stringify({ type: 'text_transform', payload: { text: 'alpha', operation: 'uppercase' } })
    });
    assert.equal(r1.status, 201);
    const b1 = await r1.json();
    assert.equal(b1.replayed, false);
    assert.ok(b1.jobId.startsWith('job_'));

    const r2 = await fetch(`${baseUrl}/v1/jobs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'Idempotency-Key': 'api-idem-1' },
      body: JSON.stringify({ type: 'text_transform', payload: { text: 'alpha', operation: 'uppercase' } })
    });
    assert.equal(r2.status, 200);
    const b2 = await r2.json();
    assert.equal(b2.replayed, true);
    assert.equal(b2.jobId, b1.jobId);

    const rConflict = await fetch(`${baseUrl}/v1/jobs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'Idempotency-Key': 'api-idem-1' },
      body: JSON.stringify({ type: 'text_transform', payload: { text: 'beta', operation: 'uppercase' } })
    });
    assert.equal(rConflict.status, 409);
    assert.equal((await rConflict.json()).error.code, 'IDEMPOTENCY_CONFLICT');

    // Submit 2 more jobs to test pagination and filters
    await fetch(`${baseUrl}/v1/jobs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ type: 'text_transform', payload: { text: 'gamma' } })
    });
    await fetch(`${baseUrl}/v1/jobs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ type: 'flaky_task', payload: { failAttempts: 0 } })
    });

    const page1 = await (await fetch(`${baseUrl}/v1/jobs?limit=2&offset=0&status=pending`)).json();
    assert.equal(page1.items.length, 2);
    assert.equal(page1.pagination.total, 3);
    assert.equal(page1.pagination.hasMore, true);

    const filtered = await (await fetch(`${baseUrl}/v1/jobs?type=flaky_task`)).json();
    assert.equal(filtered.pagination.total, 1);
  });

  it('exposes DLQ inspection, DLQ retry, and accurate metrics formulas end-to-end', async () => {
    const worker = new WorkerRuntime({
      store,
      workerId: 'api-worker-1',
      concurrency: 2,
      pollIntervalMs: 25,
      logger: silentLogger
    });
    await worker.start();

    // 1 success + 1 permanent failure (DLQ)
    const okSub = await (
      await fetch(`${baseUrl}/v1/jobs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ type: 'text_transform', payload: { text: 'win', operation: 'reverse' } })
      })
    ).json();

    const failSub = await (
      await fetch(`${baseUrl}/v1/jobs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          type: 'flaky_task',
          payload: { failAttempts: 5 },
          maxAttempts: 2,
          backoffBaseMs: 30,
          backoffMaxMs: 100
        })
      })
    ).json();

    const deadline = Date.now() + 5000;
    while (Date.now() < deadline) {
      const m = await (await fetch(`${baseUrl}/v1/metrics?windowSeconds=60`)).json();
      if (m.countsByStatus.completed === 1 && m.countsByStatus.dead === 1) break;
      await sleep(30);
    }

    const metrics = await (await fetch(`${baseUrl}/v1/metrics?windowSeconds=60`)).json();
    assert.equal(metrics.queue.depth, 0);
    assert.equal(metrics.countsByStatus.completed, 1);
    assert.equal(metrics.countsByStatus.dead, 1);
    assert.equal(metrics.rates.failureRate.numerator, 1);
    assert.equal(metrics.rates.failureRate.denominator, 2);
    assert.equal(metrics.rates.failureRate.value, 0.5);
    assert.equal(metrics.rates.retryRate.numerator, 1);
    assert.equal(metrics.rates.retryRate.denominator, 2);
    assert.equal(metrics.workers.healthy, 1);

    const okJob = await (await fetch(`${baseUrl}/v1/jobs/${okSub.jobId}`)).json();
    assert.equal(okJob.job.result.output, 'niw');

    // DLQ inspection
    const dlq = await (await fetch(`${baseUrl}/v1/dlq`)).json();
    assert.equal(dlq.pagination.total, 1);
    assert.equal(dlq.items[0].id, failSub.jobId);

    // Retry non-dead job -> 409
    const badRetry = await fetch(`${baseUrl}/v1/dlq/${okSub.jobId}/retry`, { method: 'POST' });
    assert.equal(badRetry.status, 409);

    // Retry missing job -> 404
    const missRetry = await fetch(`${baseUrl}/v1/dlq/job_missing/retry`, { method: 'POST' });
    assert.equal(missRetry.status, 404);

    // Retry dead job -> 200
    const goodRetry = await fetch(`${baseUrl}/v1/dlq/${failSub.jobId}/retry`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ resetAttempts: true })
    });
    assert.equal(goodRetry.status, 200);
    const retriedBody = await goodRetry.json();
    assert.equal(retriedBody.status, 'pending');
    assert.equal(retriedBody.job.dlqRetryCount, 1);

    await worker.stop();
  });

  it('serves the built-in HTML dashboard at /dashboard and redirects /ui while keeping / as JSON', async () => {
    const rootRes = await fetch(`${baseUrl}/`);
    assert.equal(rootRes.status, 200);
    const rootBody = await rootRes.json();
    assert.equal(rootBody.service, 'distributed-job-queue');
    assert.equal(rootBody.dashboard, '/dashboard');
    assert.ok(rootBody.endpoints.includes('GET /dashboard'));

    const browserRootRes = await fetch(`${baseUrl}/`, {
      headers: { Accept: 'text/html,application/xhtml+xml' },
      redirect: 'manual'
    });
    assert.equal(browserRootRes.status, 302);
    assert.equal(browserRootRes.headers.get('location'), '/dashboard');

    const uiRes = await fetch(`${baseUrl}/ui`, { redirect: 'manual' });
    assert.equal(uiRes.status, 302);
    assert.equal(uiRes.headers.get('location'), '/dashboard');

    const dashRes = await fetch(`${baseUrl}/dashboard`);
    assert.equal(dashRes.status, 200);
    assert.match(dashRes.headers.get('content-type') || '', /^text\/html/i);
    assert.equal(dashRes.headers.get('x-content-type-options'), 'nosniff');
    const html = await dashRes.text();
    assert.match(html, /Distributed Job Queue/);
    assert.match(html, /\/v1\/metrics/);

    const badDashMethod = await fetch(`${baseUrl}/dashboard`, { method: 'POST' });
    assert.equal(badDashMethod.status, 405);
  });
});
