import crypto from 'node:crypto';

/**
 * Deterministic canonical JSON stringify so semantically equal objects with
 * different key insertion orders produce the same SHA-256 request hash.
 */
export function canonicalJson(value) {
  if (value === null || typeof value !== 'object') {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map((item) => canonicalJson(item)).join(',')}]`;
  }
  const keys = Object.keys(value).sort();
  return `{${keys.map((k) => `${JSON.stringify(k)}:${canonicalJson(value[k])}`).join(',')}}`;
}

export function computeRequestHash(spec) {
  return crypto.createHash('sha256').update(canonicalJson(spec)).digest('hex');
}

/**
 * Exponential backoff delay for a failed attempt (1-indexed).
 * attempt=1 -> baseMs, attempt=2 -> baseMs*2, attempt=3 -> baseMs*4, capped at maxMs.
 * Optional jitter adds uniform noise in [0, delay * jitterRatio].
 */
export function computeBackoffDelayMs({
  attempt,
  baseMs,
  maxMs,
  jitterRatio = 0,
  randomFn = Math.random
}) {
  const safeAttempt = Math.max(1, attempt);
  const exp = Math.min(30, safeAttempt - 1);
  const baseDelay = Math.min(maxMs, baseMs * 2 ** exp);
  if (jitterRatio <= 0) {
    return Math.round(baseDelay);
  }
  const jitter = baseDelay * jitterRatio * randomFn();
  return Math.round(Math.min(maxMs, baseDelay + jitter));
}
