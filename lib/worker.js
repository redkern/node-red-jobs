'use strict';

// JOB-WRK-1..7: leaderless worker loop. Every pod claims due jobs with one
// atomic script; backpressure is the local concurrency limit.

const { decode } = require('./codec.js');
const { retryDelayMs } = require('./util.js');

/**
 * @param {{
 *   store: any, queue: string,
 *   options: { pollMs: number, batchSize: number, visibilityMs: number, concurrency: number, completion: 'ack'|'auto', maxAttempts: number, retryInitialMs: number, retryMaxMs: number },
 *   deliver: (job: object, msg: object) => void,
 *   deadLetter: (job: object, msg: object|null, reason: string) => void,
 *   onClaim?: (jobs: object[], now: number) => void,
 *   onState?: (state: object) => void,
 *   metrics: { inc: Function },
 *   log: { warn: Function, error: Function, debug?: Function },
 *   timers?: { setTimeout: Function, clearTimeout: Function }
 * }} config
 */
function createWorker(config) {
  const { store, queue, options, deliver, deadLetter, metrics, log } = config;
  const timers = config.timers || { setTimeout, clearTimeout };
  const inflight = new Map(); // `${id}\0${token}` -> { job, timer }
  let stopped = true;
  let loopTimer;
  let running = false;
  let wakeRequested = false;
  let failures = 0;
  let paused = false;
  let lagMs = 0;

  const key = (id, token) => `${id}\u0000${token}`;

  function schedule(ms) {
    if (stopped) return;
    if (loopTimer) timers.clearTimeout(loopTimer);
    loopTimer = timers.setTimeout(() => {
      loopTimer = undefined;
      tick();
    }, Math.max(0, ms));
  }

  function wake() {
    if (stopped) return;
    if (running) {
      wakeRequested = true;
      return;
    }
    schedule(0);
  }

  function release(id, token) {
    const entry = inflight.get(key(id, token));
    if (!entry) return false;
    timers.clearTimeout(entry.timer);
    inflight.delete(key(id, token));
    emitState();
    wake();
    return true;
  }

  function emitState() {
    config.onState?.({ inflight: inflight.size, concurrency: options.concurrency, paused, lagMs, failing: failures > 0 });
  }

  async function finishDead(job, msg, reason) {
    const result = await store.dead(queue, job.id, job.token);
    if (result === 'conflict') {
      metrics.inc('redkern_jobs_conflicts_total', { queue });
      return;
    }
    metrics.inc('redkern_jobs_dead_total', { queue, reason });
    deadLetter(job, msg, reason);
  }

  async function handle(job, now) {
    let decoded = null;
    try {
      decoded = decode(job.data);
    } catch (error) {
      log.warn(`Job ${job.id} in queue ${queue} cannot be decoded: ${error.message}`, { key: 'JOB_CORRUPT' });
      await finishDead(job, null, 'corrupt');
      return;
    }
    if (job.expiresAt > 0 && job.expiresAt <= now) {
      await finishDead(job, decoded, 'expired');
      return;
    }
    if (job.attempts > options.maxAttempts) {
      await finishDead(job, decoded, 'max_attempts');
      return;
    }
    const entry = { job, timer: undefined };
    // JOB-WRK-6: the slot frees itself when the visibility deadline passes
    entry.timer = timers.setTimeout(() => {
      if (inflight.get(key(job.id, job.token)) === entry) {
        inflight.delete(key(job.id, job.token));
        log.warn(`Job ${job.id} in queue ${queue} was not acknowledged within visibility; it will be redelivered`, { key: 'JOB_VISIBILITY_EXPIRED' });
        emitState();
        wake();
      }
    }, options.visibilityMs);
    inflight.set(key(job.id, job.token), entry);
    try {
      deliver(job, decoded);
    } catch (error) {
      log.error(`Delivering job ${job.id} failed: ${error.message}`, { key: 'JOB_DELIVER_FAILED' });
    }
    if (options.completion === 'auto') {
      release(job.id, job.token);
      const result = await store.ack(queue, job.id, job.token);
      if (result === 'conflict') metrics.inc('redkern_jobs_conflicts_total', { queue });
      else metrics.inc('redkern_jobs_acked_total', { queue });
    }
  }

  async function tick() {
    if (stopped || running) return;
    running = true;
    wakeRequested = false;
    let delay = options.pollMs;
    try {
      const free = options.concurrency - inflight.size;
      const want = Math.min(options.batchSize, Math.max(0, free));
      const result = await store.claim(queue, want, options.visibilityMs);
      failures = 0;
      paused = result.paused;
      if (result.jobs.length) {
        metrics.inc('redkern_jobs_claimed_total', { queue }, result.jobs.length);
        lagMs = Math.max(0, ...result.jobs.map((job) => result.now - job.dueAt));
        config.onClaim?.(result.jobs, result.now);
      } else if (want > 0) {
        lagMs = 0;
      }
      for (const job of result.jobs) {
        if (stopped) break;
        try {
          await handle(job, result.now);
        } catch (error) {
          log.error(`Job ${job.id} handling failed: ${error.message}`, { key: 'JOB_HANDLE_FAILED' });
        }
      }
      if (want === 0) delay = options.pollMs;
      else if (result.jobs.length >= want) delay = 0;
      else if (result.paused) delay = options.pollMs;
      else if (result.nextInMs >= 0) delay = Math.min(result.nextInMs, options.pollMs);
    } catch (error) {
      failures += 1;
      delay = Math.min(options.pollMs * 2 ** Math.min(failures, 5), 30000);
      log.warn(`Claim from queue ${queue} failed: ${error.message}`, { key: 'JOB_CLAIM_FAILED' });
    } finally {
      running = false;
    }
    emitState();
    schedule(wakeRequested ? 0 : delay);
  }

  /**
   * JOB-WRK-4/5: ack or nack a job this worker (or another on the pod) delivered.
   * @returns {Promise<{ result: string, dead?: boolean }>}
   */
  async function complete(job, action, { retryAfterMs, msg } = {}) {
    release(job.id, job.token);
    if (action === 'ack') {
      const result = await store.ack(queue, job.id, job.token);
      metrics.inc(result === 'conflict' ? 'redkern_jobs_conflicts_total' : 'redkern_jobs_acked_total', { queue });
      return { result };
    }
    if (job.attempts >= options.maxAttempts) {
      const result = await store.dead(queue, job.id, job.token);
      if (result === 'conflict') {
        metrics.inc('redkern_jobs_conflicts_total', { queue });
        return { result };
      }
      metrics.inc('redkern_jobs_dead_total', { queue, reason: 'max_attempts' });
      deadLetter(job, msg, 'max_attempts');
      return { result, dead: true };
    }
    const delay = Number.isFinite(retryAfterMs) && retryAfterMs >= 0
      ? retryAfterMs
      : retryDelayMs(job.attempts, { initialMs: options.retryInitialMs, maxMs: options.retryMaxMs });
    const result = await store.nack(queue, job.id, job.token, delay);
    metrics.inc(result === 'conflict' ? 'redkern_jobs_conflicts_total' : 'redkern_jobs_nacked_total', { queue });
    return { result, retryInMs: delay };
  }

  return {
    start() {
      if (!stopped) return;
      stopped = false;
      schedule(0);
    },
    /** JOB-WRK-7: stop claiming; in-flight jobs come back through visibility. */
    stop() {
      stopped = true;
      if (loopTimer) timers.clearTimeout(loopTimer);
      loopTimer = undefined;
      for (const entry of inflight.values()) timers.clearTimeout(entry.timer);
      inflight.clear();
    },
    holds(id, token) {
      return inflight.has(key(id, token));
    },
    release,
    complete,
    wake,
    tick,
    get inflight() { return inflight.size; },
    get running() { return !stopped; }
  };
}

module.exports = { createWorker };
