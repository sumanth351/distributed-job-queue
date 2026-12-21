const LEVEL_PRIORITY = {
  debug: 10,
  info: 20,
  warn: 30,
  error: 40,
  silent: 99
};

const SENSITIVE_KEY_PATTERN =
  /^(password|passwd|secret|token|apikey|api_key|authorization|auth|cookie|credential|ssn|creditcard|credit_card|payload|privatekey|private_key)$/i;

export function redactValue(value, depth = 0) {
  if (depth > 5) return '[MAX_DEPTH]';
  if (value === null || value === undefined) return value;
  if (typeof value === 'string') {
    return value.length > 512 ? `${value.slice(0, 512)}...[truncated:${value.length}]` : value;
  }
  if (typeof value !== 'object') return value;
  if (value instanceof Error) {
    return {
      name: value.name,
      message: value.message,
      code: value.code
    };
  }
  if (Array.isArray(value)) {
    return value.slice(0, 20).map((item) => redactValue(item, depth + 1));
  }
  const out = {};
  for (const [k, v] of Object.entries(value)) {
    if (SENSITIVE_KEY_PATTERN.test(k)) {
      out[k] = '[REDACTED]';
    } else {
      out[k] = redactValue(v, depth + 1);
    }
  }
  return out;
}

export function summarizePayload(payload) {
  if (payload === null || payload === undefined) return { kind: String(payload), sizeBytes: 0 };
  if (typeof payload !== 'object' || Array.isArray(payload)) {
    return { kind: Array.isArray(payload) ? 'array' : typeof payload };
  }
  let sizeBytes = 0;
  try {
    sizeBytes = Buffer.byteLength(JSON.stringify(payload), 'utf8');
  } catch {
    sizeBytes = -1;
  }
  return {
    keys: Object.keys(payload).slice(0, 20),
    sizeBytes
  };
}

export function createLogger({ service = 'queue', level = 'info', baseFields = {}, stream = process.stdout } = {}) {
  const threshold = LEVEL_PRIORITY[level] ?? LEVEL_PRIORITY.info;

  function emit(lvl, msg, fields = {}) {
    if ((LEVEL_PRIORITY[lvl] ?? 20) < threshold) return;
    const entry = {
      timestamp: new Date().toISOString(),
      level: lvl,
      service,
      msg,
      ...redactValue(baseFields),
      ...redactValue(fields)
    };
    stream.write(`${JSON.stringify(entry)}\n`);
  }

  return {
    debug: (msg, fields) => emit('debug', msg, fields),
    info: (msg, fields) => emit('info', msg, fields),
    warn: (msg, fields) => emit('warn', msg, fields),
    error: (msg, fields) => emit('error', msg, fields),
    child: (extraFields) =>
      createLogger({
        service,
        level,
        stream,
        baseFields: { ...baseFields, ...extraFields }
      })
  };
}
