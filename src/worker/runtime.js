import os from 'node:os';
import { getHandler, JobAbortedError, sleep } from '../handlers/index.js';
import { LeaseLostError } from '../storage/errors.js';

export class WorkerRuntime {
  constructor({
    store,
    workerId,
    concurrency = 2,
    pollIntervalMs = 150,
    leaseDurationMs = 10_000,
    heartbeatIntervalMs = 3_000,
    shutdownTimeoutMs = 5_000,
    heartbeatEnabled = true,
    logger
  }) {
    this.store = store;
    this.workerId = workerId;
    this.concurrency = concurrency;
    this.pollIntervalMs = pollIntervalMs;
    this.leaseDurationMs = leaseDurationMs;
    this.heartbeatIntervalMs = heartbeatIntervalMs;
    this.shutdownTimeoutMs = shutdownTimeoutMs;
    this.heartbeatEnabled = heartbeatEnabled;
    this.logger = logger.child({ workerId });

    this.running = false;
    this.draining = false;
    this.stopPromise = null;
    this.loopPromises = [];
    this.workerHeartbeatTimer = null;
    this.inFlight = new Map(); // jobId -> { jobId, leaseToken, startedAt, controller, donePromise }
  }

  async start() {
    if (this.running) return;
    this.running = true;
    this.draining = false;

    await this.store.registerWorker({
      workerId: this.workerId,
      pid: process.pid,
      hostname: os.hostname(),
      concurrency: this.concurrency
    });

    this.logger.info('Worker started', {
      concurrency: this.concurrency,
      leaseDurationMs: this.leaseDurationMs,
      heartbeatIntervalMs: this.heartbeatIntervalMs,
      pollIntervalMs: this.pollIntervalMs,
      shutdownTimeoutMs: this.shutdownTimeoutMs
    });

    if (this.heartbeatEnabled) {
      this.workerHeartbeatTimer = setInterval(() => {
        const status = this.draining ? 'draining' : 'active';
        this.store.heartbeatWorker({ workerId: this.workerId, status }).catch((err) => {
          this.logger.warn('Worker heartbeat failed', { error: err });
        });
      }, Math.min(this.heartbeatIntervalMs, 3_000));
      this.workerHeartbeatTimer.unref?.();
    }

    for (let slot = 0; slot < this.concurrency; slot++) {
      this.loopPromises.push(this._runSlot(slot));
    }
  }

  async _runSlot(slot) {
    while (this.running && !this.draining) {
      let claimed = null;
      try {
        claimed = await this.store.claimNextJob({
          workerId: this.workerId,
          leaseDurationMs: this.leaseDurationMs
        });
      } catch (err) {
        this.logger.error('Failed to claim job', { slot, error: err });
        await sleep(this.pollIntervalMs).catch(() => {});
        continue;
      }

      if (!claimed) {
        await sleep(this.pollIntervalMs).catch(() => {});
        continue;
      }

      if (!this.running || this.draining) {
        await this.store
          .releaseJob({
            jobId: claimed.job.id,
            workerId: this.workerId,
            leaseToken: claimed.leaseToken,
            reason: 'graceful_shutdown_after_claim',
            durationMs: 0,
            refundAttempt: true
          })
          .catch((err) => this.logger.warn('Failed to release post-drain claimed job', { jobId: claimed.job.id, error: err }));
        break;
      }

      await this._executeClaim(claimed, slot);
    }
  }

  async _executeClaim(claimed, slot) {
    const { job, leaseToken, recovered } = claimed;
    const startedAt = Date.now();
    const controller = new AbortController();
    let leaseLost = false;
    let released = false;

    const jobLogger = this.logger.child({
      jobId: job.id,
      jobType: job.type,
      attempt: job.attempts,
      slot
    });

    jobLogger.info('Claimed job', {
      recovered,
      maxAttempts: job.maxAttempts,
      leaseExpiresAt: job.leaseExpiresAt
    });

    let jobHeartbeatTimer = null;
    if (this.heartbeatEnabled) {
      jobHeartbeatTimer = setInterval(async () => {
        if (controller.signal.aborted || leaseLost) return;
        try {
          const ok = await this.store.heartbeatJob({
            jobId: job.id,
            workerId: this.workerId,
            leaseToken,
            leaseDurationMs: this.leaseDurationMs
          });
          if (!ok) {
            leaseLost = true;
            controller.abort();
            jobLogger.warn('Lease lost during heartbeat');
          }
        } catch (err) {
          jobLogger.warn('Job heartbeat error', { error: err });
        }
      }, this.heartbeatIntervalMs);
      jobHeartbeatTimer.unref?.();
    }

    const entry = {
      jobId: job.id,
      leaseToken,
      startedAt,
      controller,
      markReleased: () => {
        released = true;
        if (jobHeartbeatTimer) {
          clearInterval(jobHeartbeatTimer);
          jobHeartbeatTimer = null;
        }
      },
      donePromise: null
    };

    const runPromise = (async () => {
      try {
        const handler = getHandler(job.type);
        if (!handler) {
          const err = new Error(`No handler registered for job type "${job.type}"`);
          err.retryable = false;
          throw err;
        }
        const result = await handler.execute(job, {
          workerId: this.workerId,
          signal: controller.signal,
          store: this.store,
          logger: jobLogger
        });

        if (released || leaseLost) {
          return;
        }

        const durationMs = Date.now() - startedAt;
        await this.store.completeJob({
          jobId: job.id,
          workerId: this.workerId,
          leaseToken,
          result,
          durationMs
        });
        jobLogger.info('Job completed', { durationMs });
      } catch (err) {
        if (released || leaseLost || err instanceof LeaseLostError) {
          jobLogger.warn('Skipped job finalization because lease was released or lost', {
            released,
            leaseLost
          });
          return;
        }

        const durationMs = Date.now() - startedAt;
        if (err instanceof JobAbortedError && this.draining) {
          await this.store
            .releaseJob({
              jobId: job.id,
              workerId: this.workerId,
              leaseToken,
              reason: 'graceful_shutdown_aborted',
              durationMs,
              refundAttempt: true
            })
            .catch((relErr) => jobLogger.warn('Failed to release aborted job', { error: relErr }));
          released = true;
          jobLogger.info('Job released during graceful shutdown', { durationMs });
          return;
        }

        const retryable = err?.retryable !== false;
        try {
          const outcome = await this.store.failJob({
            jobId: job.id,
            workerId: this.workerId,
            leaseToken,
            error: err,
            durationMs,
            retryable
          });
          if (outcome.deadLettered) {
            jobLogger.error('Job moved to DLQ', {
              durationMs,
              reason: outcome.job.dlqReason,
              error: err.message
            });
          } else {
            jobLogger.warn('Job failed and scheduled for retry', {
              durationMs,
              retryDelayMs: outcome.retryDelayMs,
              nextRunAt: outcome.job.nextRunAt,
              error: err.message
            });
          }
        } catch (failErr) {
          if (failErr instanceof LeaseLostError) {
            jobLogger.warn('Lease lost while recording failure');
          } else {
            jobLogger.error('Error recording job failure', { error: failErr });
          }
        }
      } finally {
        if (jobHeartbeatTimer) {
          clearInterval(jobHeartbeatTimer);
          jobHeartbeatTimer = null;
        }
        if (this.inFlight.get(job.id) === entry) {
          this.inFlight.delete(job.id);
        }
      }
    })();

    entry.donePromise = runPromise;
    this.inFlight.set(job.id, entry);
    await runPromise;
  }

  /**
   * Graceful shutdown:
   * 1. Transition worker status to 'draining' and stop claiming new work.
   * 2. Wait up to shutdownTimeoutMs for in-flight jobs to finish naturally.
   * 3. Abort & safely release any remaining in-flight jobs back to 'pending'.
   * 4. Mark worker 'stopped'.
   */
  async stop() {
    if (this.stopPromise) return this.stopPromise;
    this.stopPromise = this._doStop();
    return this.stopPromise;
  }

  async _doStop() {
    if (!this.running) return { drainedCleanly: true, releasedJobIds: [] };
    this.draining = true;
    this.logger.info('Worker draining: stopping new job claims', {
      inFlightCount: this.inFlight.size,
      shutdownTimeoutMs: this.shutdownTimeoutMs
    });

    await this.store.heartbeatWorker({ workerId: this.workerId, status: 'draining' }).catch(() => {});

    const releasedJobIds = [];
    const activeEntries = Array.from(this.inFlight.values());

    if (activeEntries.length > 0) {
      let timer;
      const timeoutPromise = new Promise((resolve) => {
        timer = setTimeout(() => resolve('timeout'), this.shutdownTimeoutMs);
        timer.unref?.();
      });

      const waitAll = Promise.allSettled(activeEntries.map((e) => e.donePromise)).then(() => 'done');
      const winner = await Promise.race([waitAll, timeoutPromise]);
      clearTimeout(timer);

      if (winner === 'timeout') {
        this.logger.warn('Graceful shutdown timeout reached; releasing remaining in-flight jobs', {
          remaining: this.inFlight.size
        });
        for (const entry of Array.from(this.inFlight.values())) {
          entry.markReleased();
          entry.controller.abort();
          const rel = await this.store
            .releaseJob({
              jobId: entry.jobId,
              workerId: this.workerId,
              leaseToken: entry.leaseToken,
              reason: 'graceful_shutdown_timeout',
              durationMs: Date.now() - entry.startedAt,
              refundAttempt: true
            })
            .catch(() => null);
          if (rel) {
            releasedJobIds.push(entry.jobId);
            this.logger.info('Released in-flight job on shutdown timeout', { jobId: entry.jobId });
          }
        }
      }
    }

    this.running = false;
    let loopTimer;
    const loopGrace = new Promise((resolve) => {
      loopTimer = setTimeout(resolve, 250);
      loopTimer.unref?.();
    });
    await Promise.race([Promise.allSettled(this.loopPromises), loopGrace]);
    clearTimeout(loopTimer);
    this.loopPromises = [];

    if (this.workerHeartbeatTimer) {
      clearInterval(this.workerHeartbeatTimer);
      this.workerHeartbeatTimer = null;
    }

    await this.store.markWorkerStopped({ workerId: this.workerId }).catch((err) => {
      this.logger.warn('Failed to mark worker stopped', { error: err });
    });

    this.logger.info('Worker stopped', { releasedCount: releasedJobIds.length });
    return {
      drainedCleanly: releasedJobIds.length === 0,
      releasedJobIds
    };
  }
}
