import crypto from 'node:crypto';
import fs from 'node:fs';
import http from 'node:http';
import { fileURLToPath } from 'node:url';
import { listHandlerTypes, validateJobSubmission } from '../handlers/index.js';
import { summarizePayload } from '../logger.js';
import { NotFoundError, QueueError, ValidationError } from '../storage/errors.js';

const DASHBOARD_PATH = fileURLToPath(new URL('./dashboard.html', import.meta.url));
let cachedDashboardHtml = null;

function getDashboardHtml() {
  if (cachedDashboardHtml === null) {
    cachedDashboardHtml = fs.readFileSync(DASHBOARD_PATH, 'utf8');
  }
  return cachedDashboardHtml;
}

const VALID_STATUSES = new Set(['pending', 'running', 'completed', 'dead']);
const VALID_SORTS = new Set(['created_at_desc', 'created_at_asc']);

function sendJson(res, statusCode, body, requestId) {
  const payload = JSON.stringify(body);
  res.writeHead(statusCode, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(payload),
    'X-Request-Id': requestId,
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
    'Access-Control-Allow-Headers': 'Content-Type, Idempotency-Key, X-Request-Id'
  });
  res.end(payload);
}

async function readJsonBody(req, maxBodyBytes, { optional = false } = {}) {
  const chunks = [];
  let totalBytes = 0;

  for await (const chunk of req) {
    totalBytes += chunk.length;
    if (totalBytes > maxBodyBytes) {
      throw new QueueError('PAYLOAD_TOO_LARGE', `Request body exceeds ${maxBodyBytes} bytes`, 413);
    }
    chunks.push(chunk);
  }

  const raw = Buffer.concat(chunks).toString('utf8').trim();
  if (!raw) {
    if (optional) return {};
    throw new ValidationError('Request body must be a valid JSON object');
  }

  let parsed;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new ValidationError('Malformed JSON in request body');
  }

  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new ValidationError('Request body must be a JSON object');
  }
  return parsed;
}

function parseQueryInt(url, key, fallback, { min = 0, max = 1000 } = {}) {
  const raw = url.searchParams.get(key);
  if (raw === null || raw === '') return fallback;
  if (!/^\d+$/.test(raw)) {
    throw new ValidationError(`Query parameter "${key}" must be an integer between ${min} and ${max}`);
  }
  const value = Number.parseInt(raw, 10);
  if (!Number.isFinite(value) || value < min || value > max) {
    throw new ValidationError(`Query parameter "${key}" must be between ${min} and ${max}`);
  }
  return value;
}

function parseRunAt(value) {
  if (value === undefined || value === null) return Date.now();
  if (typeof value === 'number' && Number.isFinite(value) && value >= 0) {
    return Math.round(value);
  }
  if (typeof value === 'string') {
    const ms = Date.parse(value);
    if (Number.isFinite(ms)) return ms;
  }
  throw new ValidationError('Field "runAt" must be an ISO-8601 timestamp string or epoch milliseconds');
}

function resolveIdempotencyKey(req, body) {
  const headerRaw = req.headers['idempotency-key'];
  const headerKey =
    typeof headerRaw === 'string' && headerRaw.trim().length > 0 ? headerRaw.trim() : null;
  const bodyKeyRaw = body.idempotencyKey;

  if (bodyKeyRaw !== undefined && bodyKeyRaw !== null) {
    if (typeof bodyKeyRaw !== 'string' || bodyKeyRaw.trim().length === 0) {
      throw new ValidationError('Field "idempotencyKey" must be a non-empty string');
    }
  }
  const bodyKey = typeof bodyKeyRaw === 'string' ? bodyKeyRaw.trim() : null;

  if (headerKey && bodyKey && headerKey !== bodyKey) {
    throw new ValidationError(
      'Conflicting idempotency keys provided in Idempotency-Key header and request body'
    );
  }
  const key = headerKey ?? bodyKey;
  if (key && key.length > 200) {
    throw new ValidationError('Idempotency key must be at most 200 characters');
  }
  return key;
}

function safeDecodeParam(raw, label = 'id') {
  try {
    return decodeURIComponent(raw);
  } catch {
    throw new ValidationError(`Malformed URL encoding in path parameter "${label}"`);
  }
}

export function createApiServer({ store, config, logger }) {
  const startedAtMs = Date.now();

  const server = http.createServer(async (req, res) => {
    const reqStart = Date.now();
    const requestIdHeader = req.headers['x-request-id'];
    const requestId =
      typeof requestIdHeader === 'string' && requestIdHeader.trim().length > 0
        ? requestIdHeader.trim()
        : `req_${crypto.randomUUID()}`;
    const url = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
    const pathname = url.pathname;
    const method = (req.method || 'GET').toUpperCase();

    let statusCode = 500;
    let logJobId;

    try {
      if (method === 'OPTIONS') {
        statusCode = 204;
        res.writeHead(204, {
          'Access-Control-Allow-Origin': '*',
          'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
          'Access-Control-Allow-Headers': 'Content-Type, Idempotency-Key, X-Request-Id'
        });
        res.end();
        return;
      }

      // GET / (redirect browsers to /dashboard; keep JSON for API clients)
      if (pathname === '/' && method === 'GET') {
        const accept = String(req.headers.accept || '');
        if (accept.includes('text/html')) {
          statusCode = 302;
          res.writeHead(statusCode, {
            Location: '/dashboard',
            'X-Request-Id': requestId
          });
          res.end();
          return;
        }
        statusCode = 200;
        sendJson(
          res,
          statusCode,
          {
            service: 'distributed-job-queue',
            storageDriver: store.driver,
            dashboard: '/dashboard',
            handlers: listHandlerTypes(),
            endpoints: [
              'GET /dashboard',
              'GET /health',
              'POST /v1/jobs',
              'GET /v1/jobs',
              'GET /v1/jobs/:id',
              'GET /v1/dlq',
              'POST /v1/dlq/:id/retry',
              'GET /v1/metrics'
            ]
          },
          requestId
        );
        return;
      }

      // GET /ui -> redirect to /dashboard
      if ((pathname === '/ui' || pathname === '/ui/') && method === 'GET') {
        statusCode = 302;
        res.writeHead(statusCode, {
          Location: '/dashboard',
          'X-Request-Id': requestId
        });
        res.end();
        return;
      }

      // GET /dashboard
      if ((pathname === '/dashboard' || pathname === '/dashboard/') && method === 'GET') {
        const html = getDashboardHtml();
        statusCode = 200;
        res.writeHead(statusCode, {
          'Content-Type': 'text/html; charset=utf-8',
          'Content-Length': Buffer.byteLength(html),
          'Cache-Control': 'no-store',
          'X-Content-Type-Options': 'nosniff',
          'Referrer-Policy': 'no-referrer',
          'X-Request-Id': requestId
        });
        res.end(html);
        return;
      }

      // GET /health
      if (pathname === '/health' && method === 'GET') {
        try {
          const ping = await store.ping();
          const healthy = Boolean(ping.reachable);
          statusCode = healthy ? 200 : 503;
          sendJson(
            res,
            statusCode,
            {
              status: healthy ? 'ok' : 'degraded',
              storage: ping,
              uptimeSeconds: Number(((Date.now() - startedAtMs) / 1000).toFixed(2)),
              timestamp: new Date().toISOString()
            },
            requestId
          );
        } catch (err) {
          statusCode = 503;
          sendJson(
            res,
            statusCode,
            {
              status: 'degraded',
              storage: {
                driver: store.driver,
                reachable: false,
                error: err.message
              },
              uptimeSeconds: Number(((Date.now() - startedAtMs) / 1000).toFixed(2)),
              timestamp: new Date().toISOString()
            },
            requestId
          );
        }
        return;
      }

      // POST /v1/jobs
      if (pathname === '/v1/jobs' && method === 'POST') {
        const body = await readJsonBody(req, config.maxBodyBytes, { optional: false });
        const { type, payload } = body;
        validateJobSubmission(type, payload);

        const idempotencyKey = resolveIdempotencyKey(req, body);

        let maxAttempts = config.defaultMaxAttempts;
        if (body.maxAttempts !== undefined) {
          if (
            !Number.isInteger(body.maxAttempts) ||
            body.maxAttempts < 1 ||
            body.maxAttempts > config.maxAllowedAttempts
          ) {
            throw new ValidationError(
              `Field "maxAttempts" must be an integer between 1 and ${config.maxAllowedAttempts}`
            );
          }
          maxAttempts = body.maxAttempts;
        }

        let backoffBaseMs = config.backoffBaseMs;
        if (body.backoffBaseMs !== undefined) {
          if (!Number.isInteger(body.backoffBaseMs) || body.backoffBaseMs < 10 || body.backoffBaseMs > 600_000) {
            throw new ValidationError('Field "backoffBaseMs" must be an integer between 10 and 600000');
          }
          backoffBaseMs = body.backoffBaseMs;
        }

        let backoffMaxMs = Math.max(config.backoffMaxMs, backoffBaseMs);
        if (body.backoffMaxMs !== undefined) {
          if (
            !Number.isInteger(body.backoffMaxMs) ||
            body.backoffMaxMs < backoffBaseMs ||
            body.backoffMaxMs > 3_600_000
          ) {
            throw new ValidationError(
              'Field "backoffMaxMs" must be an integer >= backoffBaseMs and <= 3600000'
            );
          }
          backoffMaxMs = body.backoffMaxMs;
        }

        const runAtMs = parseRunAt(body.runAt);

        const { job, replayed } = await store.enqueueJob({
          type,
          payload,
          idempotencyKey,
          maxAttempts,
          backoffBaseMs,
          backoffMaxMs,
          runAtMs
        });

        logJobId = job.id;
        statusCode = replayed ? 200 : 201;

        logger.info(replayed ? 'Job submission replayed (idempotent)' : 'Job submitted', {
          requestId,
          jobId: job.id,
          jobType: job.type,
          replayed,
          hasIdempotencyKey: Boolean(idempotencyKey),
          payloadSummary: summarizePayload(payload)
        });

        sendJson(
          res,
          statusCode,
          {
            jobId: job.id,
            status: job.status,
            replayed,
            job
          },
          requestId
        );
        return;
      }

      // GET /v1/jobs
      if (pathname === '/v1/jobs' && method === 'GET') {
        const status = url.searchParams.get('status') || null;
        if (status && !VALID_STATUSES.has(status)) {
          throw new ValidationError(
            `Query parameter "status" must be one of: ${Array.from(VALID_STATUSES).join(', ')}`
          );
        }
        const sort = url.searchParams.get('sort') || 'created_at_desc';
        if (!VALID_SORTS.has(sort)) {
          throw new ValidationError(
            `Query parameter "sort" must be one of: ${Array.from(VALID_SORTS).join(', ')}`
          );
        }
        const limit = parseQueryInt(url, 'limit', 20, { min: 1, max: 100 });
        const offset = parseQueryInt(url, 'offset', 0, { min: 0, max: 1_000_000 });
        const type = url.searchParams.get('type') || null;
        const workerId = url.searchParams.get('workerId') || null;
        const idempotencyKey = url.searchParams.get('idempotencyKey') || null;

        const result = await store.listJobs({
          status,
          type,
          workerId,
          idempotencyKey,
          limit,
          offset,
          sort
        });

        statusCode = 200;
        sendJson(res, statusCode, result, requestId);
        return;
      }

      // GET /v1/jobs/:id
      const jobMatch = pathname.match(/^\/v1\/jobs\/([^/]+)$/);
      if (jobMatch && method === 'GET') {
        const jobId = safeDecodeParam(jobMatch[1], 'id');
        const includeAttemptsRaw = url.searchParams.get('includeAttempts');
        const includeAttempts = includeAttemptsRaw !== 'false';
        const job = await store.getJob(jobId, { includeAttempts });
        if (!job) {
          throw new NotFoundError(`Job "${jobId}" not found`);
        }
        logJobId = job.id;
        statusCode = 200;
        sendJson(res, statusCode, { job }, requestId);
        return;
      }

      // GET /v1/dlq
      if (pathname === '/v1/dlq' && method === 'GET') {
        const limit = parseQueryInt(url, 'limit', 20, { min: 1, max: 100 });
        const offset = parseQueryInt(url, 'offset', 0, { min: 0, max: 1_000_000 });
        const type = url.searchParams.get('type') || null;
        const result = await store.listDlqJobs({ type, limit, offset });
        statusCode = 200;
        sendJson(res, statusCode, result, requestId);
        return;
      }

      // POST /v1/dlq/:id/retry
      const dlqRetryMatch = pathname.match(/^\/v1\/dlq\/([^/]+)\/retry$/);
      if (dlqRetryMatch && method === 'POST') {
        const jobId = safeDecodeParam(dlqRetryMatch[1], 'id');
        logJobId = jobId;
        const body = await readJsonBody(req, config.maxBodyBytes, { optional: true });

        let resetAttempts = true;
        if (body.resetAttempts !== undefined) {
          if (typeof body.resetAttempts !== 'boolean') {
            throw new ValidationError('Field "resetAttempts" must be a boolean');
          }
          resetAttempts = body.resetAttempts;
        }
        let maxAttempts = null;
        if (body.maxAttempts !== undefined) {
          if (
            !Number.isInteger(body.maxAttempts) ||
            body.maxAttempts < 1 ||
            body.maxAttempts > config.maxAllowedAttempts
          ) {
            throw new ValidationError(
              `Field "maxAttempts" must be an integer between 1 and ${config.maxAllowedAttempts}`
            );
          }
          maxAttempts = body.maxAttempts;
        }
        let delayMs = 0;
        if (body.delayMs !== undefined) {
          if (!Number.isInteger(body.delayMs) || body.delayMs < 0 || body.delayMs > 3_600_000) {
            throw new ValidationError('Field "delayMs" must be an integer between 0 and 3600000');
          }
          delayMs = body.delayMs;
        }

        const job = await store.retryDlqJob(jobId, { resetAttempts, maxAttempts, delayMs });
        statusCode = 200;
        logger.info('Dead-lettered job requeued for retry', {
          requestId,
          jobId: job.id,
          dlqRetryCount: job.dlqRetryCount,
          resetAttempts,
          maxAttempts: job.maxAttempts
        });
        sendJson(res, statusCode, { jobId: job.id, status: job.status, job }, requestId);
        return;
      }

      // GET /v1/metrics
      if (pathname === '/v1/metrics' && method === 'GET') {
        const windowSeconds = parseQueryInt(url, 'windowSeconds', 60, { min: 10, max: 3600 });
        const metrics = await store.getMetrics({
          windowSeconds,
          staleMs: config.workerStaleMs
        });
        statusCode = 200;
        sendJson(res, statusCode, metrics, requestId);
        return;
      }

      // Method / route errors
      const knownPaths = ['/health', '/v1/jobs', '/v1/dlq', '/v1/metrics', '/', '/dashboard', '/dashboard/', '/ui', '/ui/'];
      if (knownPaths.includes(pathname) || jobMatch || dlqRetryMatch) {
        statusCode = 405;
        sendJson(
          res,
          statusCode,
          {
            error: {
              code: 'METHOD_NOT_ALLOWED',
              message: `Method ${method} is not allowed for ${pathname}`
            },
            requestId
          },
          requestId
        );
        return;
      }

      throw new NotFoundError(`Route ${method} ${pathname} not found`);
    } catch (err) {
      if (err instanceof QueueError) {
        statusCode = err.statusCode;
        sendJson(
          res,
          statusCode,
          {
            error: {
              code: err.code,
              message: err.message,
              ...(err.details ? { details: err.details } : {})
            },
            requestId
          },
          requestId
        );
      } else {
        statusCode = 500;
        logger.error('Unhandled API error', { requestId, method, path: pathname, error: err });
        sendJson(
          res,
          statusCode,
          {
            error: {
              code: 'INTERNAL_ERROR',
              message: 'An unexpected internal error occurred'
            },
            requestId
          },
          requestId
        );
      }
    } finally {
      if (pathname !== '/health' || statusCode >= 400) {
        logger.debug('HTTP request handled', {
          requestId,
          method,
          path: pathname,
          statusCode,
          durationMs: Date.now() - reqStart,
          ...(logJobId ? { jobId: logJobId } : {})
        });
      }
    }
  });

  return server;
}
