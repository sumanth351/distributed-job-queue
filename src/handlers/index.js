import { ValidationError } from '../storage/errors.js';

export class NonRetryableJobError extends Error {
  constructor(message) {
    super(message);
    this.name = 'NonRetryableJobError';
    this.retryable = false;
  }
}

export class JobAbortedError extends Error {
  constructor(message = 'Job aborted due to shutdown') {
    super(message);
    this.name = 'JobAbortedError';
    this.aborted = true;
  }
}

export function sleep(ms, { signal = undefined, respectAbort = true } = {}) {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve, reject) => {
    if (respectAbort && signal?.aborted) {
      reject(new JobAbortedError());
      return;
    }
    const timer = setTimeout(() => {
      if (respectAbort && signal) {
        signal.removeEventListener('abort', onAbort);
      }
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(new JobAbortedError());
    };
    if (respectAbort && signal) {
      signal.addEventListener('abort', onAbort, { once: true });
    }
  });
}

function assertObject(payload, label = 'payload') {
  if (!payload || typeof payload !== 'object' || Array.isArray(payload)) {
    throw new ValidationError(`${label} must be a JSON object`);
  }
}

function assertOptionalDelay(payload, key = 'simulateDelayMs', max = 60_000) {
  if (payload[key] === undefined) return 0;
  if (!Number.isInteger(payload[key]) || payload[key] < 0 || payload[key] > max) {
    throw new ValidationError(`payload.${key} must be an integer between 0 and ${max}`);
  }
  return payload[key];
}

const TEXT_OPERATIONS = new Set(['uppercase', 'lowercase', 'reverse', 'slugify', 'word_count']);

const HANDLERS = {
  text_transform: {
    description: 'Deterministic text transform (uppercase, lowercase, reverse, slugify, word_count)',
    validate(payload) {
      assertObject(payload);
      if (typeof payload.text !== 'string' || payload.text.length === 0) {
        throw new ValidationError('payload.text must be a non-empty string');
      }
      if (payload.text.length > 100_000) {
        throw new ValidationError('payload.text must be at most 100000 characters');
      }
      const op = payload.operation ?? 'uppercase';
      if (!TEXT_OPERATIONS.has(op)) {
        throw new ValidationError(
          `payload.operation must be one of: ${Array.from(TEXT_OPERATIONS).join(', ')}`
        );
      }
      assertOptionalDelay(payload, 'simulateDelayMs', 60_000);
    },
    async execute(job, ctx) {
      const { text, operation = 'uppercase', simulateDelayMs = 0 } = job.payload;
      if (simulateDelayMs > 0) {
        await sleep(simulateDelayMs, { signal: ctx.signal, respectAbort: true });
      }
      let output;
      switch (operation) {
        case 'uppercase':
          output = text.toUpperCase();
          break;
        case 'lowercase':
          output = text.toLowerCase();
          break;
        case 'reverse':
          output = Array.from(text).reverse().join('');
          break;
        case 'slugify':
          output = text
            .toLowerCase()
            .trim()
            .replace(/[^a-z0-9\s-]/g, '')
            .replace(/\s+/g, '-')
            .replace(/-+/g, '-');
          break;
        case 'word_count':
          output = text.trim() === '' ? 0 : text.trim().split(/\s+/).length;
          break;
        default:
          throw new NonRetryableJobError(`Unsupported text operation: ${operation}`);
      }
      return {
        operation,
        inputLength: text.length,
        output,
        processedBy: ctx.workerId,
        attempt: job.attempts
      };
    }
  },

  flaky_task: {
    description: 'Simulates transient or permanent failures to exercise retries, backoff, and DLQ',
    validate(payload) {
      assertObject(payload);
      if (payload.failAttempts !== undefined) {
        if (!Number.isInteger(payload.failAttempts) || payload.failAttempts < 0 || payload.failAttempts > 20) {
          throw new ValidationError('payload.failAttempts must be an integer between 0 and 20');
        }
      }
      if (payload.failRate !== undefined) {
        if (typeof payload.failRate !== 'number' || payload.failRate < 0 || payload.failRate > 1) {
          throw new ValidationError('payload.failRate must be a number between 0 and 1');
        }
      }
      if (payload.permanentError !== undefined && typeof payload.permanentError !== 'boolean') {
        throw new ValidationError('payload.permanentError must be a boolean');
      }
      assertOptionalDelay(payload, 'workMs', 60_000);
    },
    async execute(job, ctx) {
      const {
        value = 'ok',
        failAttempts = 0,
        failRate = 0,
        workMs = 0,
        errorMessage = 'Simulated transient handler failure',
        permanentError = false
      } = job.payload;

      if (workMs > 0) {
        await sleep(workMs, { signal: ctx.signal, respectAbort: true });
      }
      if (permanentError) {
        throw new NonRetryableJobError(errorMessage || 'Simulated permanent failure');
      }
      if (job.attempts <= failAttempts) {
        throw new Error(`${errorMessage} (attempt ${job.attempts}/${failAttempts})`);
      }
      if (failRate > 0 && Math.random() < failRate) {
        throw new Error(`${errorMessage} (probabilistic failRate=${failRate})`);
      }
      return {
        status: 'succeeded',
        value,
        attemptsTaken: job.attempts,
        processedBy: ctx.workerId
      };
    }
  },

  idempotent_write: {
    description:
      'Applies a deduplicated side effect in handler_effects keyed by (jobId, effectKey) to stay safe under at-least-once delivery',
    validate(payload) {
      assertObject(payload);
      if (typeof payload.effectKey !== 'string' || payload.effectKey.length === 0 || payload.effectKey.length > 200) {
        throw new ValidationError('payload.effectKey must be a non-empty string (max 200 chars)');
      }
      assertOptionalDelay(payload, 'beforeEffectMs', 60_000);
      assertOptionalDelay(payload, 'afterEffectMs', 60_000);
      if (payload.respectAbort !== undefined && typeof payload.respectAbort !== 'boolean') {
        throw new ValidationError('payload.respectAbort must be a boolean');
      }
    },
    async execute(job, ctx) {
      const {
        effectKey,
        value = null,
        beforeEffectMs = 0,
        afterEffectMs = 0,
        respectAbort = true
      } = job.payload;

      if (beforeEffectMs > 0) {
        await sleep(beforeEffectMs, { signal: ctx.signal, respectAbort });
      }

      const effectRecord = await ctx.store.recordIdempotentEffect({
        jobId: job.id,
        effectKey,
        effectValue: value,
        workerId: ctx.workerId,
        attempt: job.attempts
      });

      if (afterEffectMs > 0) {
        await sleep(afterEffectMs, { signal: ctx.signal, respectAbort });
      }

      return {
        effectKey,
        applied: effectRecord.applied,
        duplicateDeliveryObserved: effectRecord.duplicate,
        invocationCount: effectRecord.invocationCount,
        appliedByWorkerId: effectRecord.appliedByWorkerId,
        appliedAttempt: effectRecord.appliedAttempt,
        storedValue: effectRecord.storedValue,
        completedByWorkerId: ctx.workerId,
        completedAttempt: job.attempts
      };
    }
  },

  slow_task: {
    description: 'Sleeps for durationMs to demonstrate worker concurrency, graceful shutdown, and lease recovery',
    validate(payload) {
      assertObject(payload);
      if (!Number.isInteger(payload.durationMs) || payload.durationMs < 0 || payload.durationMs > 120_000) {
        throw new ValidationError('payload.durationMs must be an integer between 0 and 120000');
      }
      if (payload.respectAbort !== undefined && typeof payload.respectAbort !== 'boolean') {
        throw new ValidationError('payload.respectAbort must be a boolean');
      }
    },
    async execute(job, ctx) {
      const { durationMs, label = 'slow-task', respectAbort = true } = job.payload;
      await sleep(durationMs, { signal: ctx.signal, respectAbort });
      return {
        label,
        durationMs,
        processedBy: ctx.workerId,
        attempt: job.attempts
      };
    }
  }
};

export function listHandlerTypes() {
  return Object.entries(HANDLERS).map(([type, spec]) => ({
    type,
    description: spec.description
  }));
}

export function validateJobSubmission(type, payload) {
  if (typeof type !== 'string' || !Object.prototype.hasOwnProperty.call(HANDLERS, type)) {
    throw new ValidationError(
      `Unknown job type "${type}". Supported types: ${Object.keys(HANDLERS).join(', ')}`
    );
  }
  HANDLERS[type].validate(payload);
}

export function getHandler(type) {
  return HANDLERS[type] ?? null;
}
