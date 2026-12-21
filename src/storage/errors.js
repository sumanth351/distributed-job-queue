export class QueueError extends Error {
  constructor(code, message, statusCode = 500, details = undefined) {
    super(message);
    this.name = this.constructor.name;
    this.code = code;
    this.statusCode = statusCode;
    this.details = details;
  }
}

export class ValidationError extends QueueError {
  constructor(message, details = undefined) {
    super('VALIDATION_ERROR', message, 400, details);
  }
}

export class NotFoundError extends QueueError {
  constructor(message, details = undefined) {
    super('NOT_FOUND', message, 404, details);
  }
}

export class IdempotencyConflictError extends QueueError {
  constructor(idempotencyKey, existingJobId) {
    super(
      'IDEMPOTENCY_CONFLICT',
      `Idempotency key "${idempotencyKey}" was already used with a different request payload`,
      409,
      { idempotencyKey, existingJobId }
    );
  }
}

export class InvalidStateError extends QueueError {
  constructor(message, details = undefined) {
    super('INVALID_STATE', message, 409, details);
  }
}

export class LeaseLostError extends QueueError {
  constructor(jobId, workerId) {
    super(
      'LEASE_LOST',
      `Worker "${workerId}" no longer holds a valid lease for job "${jobId}"`,
      409,
      { jobId, workerId }
    );
  }
}
