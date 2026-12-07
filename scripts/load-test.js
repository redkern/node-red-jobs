'use strict';

// rc.1 load test (JOB-NFR-2): 1 million jobs in one queue on real Redis.
//
//   REDIS_URL=redis://127.0.0.1:6379/11 node scripts/load-test.js
//
// Phase A, steady state: 1 000 000 jobs in the queue, of which STEADY_JOBS
// fall due at STEADY_RATE/s while PODS worker processes run. Measures the
// delivery lag (delivered - dueAt) and checks every job is delivered once.
// Phase B, drain: 1 000 000 jobs all due now, PODS workers drain them.
// Measures throughput, duplicates, and that Redis memory returns to baseline.
// Also: schedule rate, bytes per job, claim latency at 1M, tag cancel at 1M.

const { randomUUID } = require('node:crypto');
const { fork } = require('node:child_process');
const Redis = require('ioredis');
const { createRedisStore } = require('../lib/store-redis.js');
const { createWorker } = require('../lib/worker.js');
const { createMetrics } = require('../lib/metrics.js');
const { keyBase } = require('../lib/keys.js');
const { encode } = require('../lib/codec.js');
const { checkOnce, assertDelivery, assertPodsHealthy, steadyDuration } = require('./load-test-results.js');

const URL = process.env.REDIS_URL || 'redis://127.0.0.1:6379/11';
const TOTAL = Number(process.env.TOTAL || 1_000_000);
const PODS = Number(process.env.PODS || 3);
const CONCURRENCY = Number(process.env.CONCURRENCY || 50);
const BATCH = Number(process.env.BATCH || 10);
const STEADY_RATE = Number(process.env.STEADY_RATE || 500);
const STEADY_SECONDS = Number(process.env.STEADY_SECONDS || 120);
const DRAIN_TIMEOUT_MS = Number(process.env.DRAIN_TIMEOUT_MS || 900000);
const TAGS = 200_000;
const runQueues = new Set();
const activePods = new Set();

for (const [name, value] of Object.entries({ TOTAL, PODS, CONCURRENCY, BATCH, STEADY_RATE, STEADY_SECONDS, DRAIN_TIMEOUT_MS })) {
  if (!Number.isSafeInteger(value) || value <= 0) throw new RangeError(`${name} must be a positive safe integer`);
}
if (!Number.isSafeInteger(STEADY_RATE * STEADY_SECONDS) || TOTAL < STEADY_RATE * STEADY_SECONDS) {
  throw new RangeError('TOTAL must be at least STEADY_RATE * STEADY_SECONDS');
}

// ------------------------------------------------------------------ worker pod

if (process.argv[2] === 'pod') {
  const queue = process.argv[3];
  const client = new Redis(URL);
  const store = createRedisStore(client);
  const ids = [];
  const lags = [];
  let lastDeliveryAt = 0;
  const silent = { warn: (m) => process.send({ warn: String(m) }), error: (m) => process.send({ warn: String(m) }), debug() {} };
  const worker = createWorker({
    store,
    queue,
    options: { pollMs: 200, batchSize: BATCH, visibilityMs: 300000, concurrency: CONCURRENCY, completion: 'ack', maxAttempts: 5, retryInitialMs: 0, retryMaxMs: 0 },
    metrics: createMetrics(),
    log: silent,
    deliver: (job) => {
      lastDeliveryAt = Date.now();
      lags.push(lastDeliveryAt - job.dueAt);
      ids.push(job.id);
      setImmediate(() => {
        worker.complete(job, 'ack').catch((error) => process.send({ warn: error.message }));
      });
    },
    deadLetter: (job, _msg, reason) => process.send({ warn: `dead ${job.id} ${reason}` })
  });
  worker.start();
  const progress = setInterval(() => process.send({ progress: ids.length }), 1000);
  process.on('message', async (cmd) => {
    if (cmd !== 'stop') return;
    clearInterval(progress);
    worker.stop();
    await new Promise((r) => setTimeout(r, 300));
    await client.quit();
    process.send({ done: true, ids, lags, lastDeliveryAt }, () => process.exit(0));
  });
  return;
}

// --------------------------------------------------------------------- driver

const client = new Redis(URL);
const store = createRedisStore(client);

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const mb = (bytes) => `${(bytes / 1048576).toFixed(1)} MB`;
const memory = async () => Number(/used_memory:(\d+)/.exec(await client.info('memory'))[1]);
function newQueue(prefix) {
  const queue = `${prefix}-${process.pid}-${randomUUID()}`;
  runQueues.add(queue);
  return queue;
}
async function clearQueue(queue) {
  let cursor = '0';
  const pattern = `${keyBase(queue)}:*`;
  do {
    const [next, keys] = await client.scan(cursor, 'MATCH', pattern, 'COUNT', 1000);
    cursor = next;
    for (let i = 0; i < keys.length; i += 500) {
      await client.unlink(...keys.slice(i, i + 500));
    }
  } while (cursor !== '0');
}
function pct(sorted, p) {
  if (!sorted.length) return 0;
  return sorted[Math.min(sorted.length - 1, Math.floor((sorted.length - 1) * p))];
}
function summary(values) {
  const sorted = Float64Array.from(values).sort();
  return { p50: pct(sorted, 0.5), p95: pct(sorted, 0.95), p99: pct(sorted, 0.99), max: sorted[sorted.length - 1] || 0 };
}

const msg = (i) => ({
  payload: { tripId: 100000000 + i, riderId: `r-${i % TAGS}`, city: 'kyiv', kind: 'review' },
  topic: 'review-push'
});

/** Pipelined schedule through the same script and arguments as the schedule node. */
async function load(queue, count, timing) {
  const started = Date.now();
  const CHUNK = 5000;
  for (let base = 0; base < count; base += CHUNK) {
    const pipeline = client.pipeline();
    for (let i = base; i < Math.min(count, base + CHUNK); i += 1) {
      const data = encode(msg(i), { maxBytes: 65536, createdAt: Date.now() }).data;
      const item = { id: `review:${100000000 + i}`, data, tags: [`rider:r-${i % TAGS}`], ttlMs: 21600000, ...timing(i) };
      pipeline.redkernJobs1(keyBase(queue), 'schedule', JSON.stringify(item), 'replace');
    }
    const results = await pipeline.exec();
    const failed = results.find(([error]) => error);
    if (failed) throw failed[0];
  }
  return (Date.now() - started) / 1000;
}

async function scheduleSteadyWindow(queue, count, rate, startAt, excluded) {
  const CHUNK = 5000;
  for (let base = 0; base < count; base += CHUNK) {
    const pipeline = client.pipeline();
    for (let i = base; i < Math.min(count, base + CHUNK); i += 1) {
      if (excluded.has(i)) continue;
      const dueAt = startAt + Math.floor(i / rate) * 1000 + (i % rate) * (1000 / rate);
      pipeline.redkernJobs1(keyBase(queue), 'move', `review:${100000000 + i}`, 'at', Math.round(dueAt));
    }
    const results = await pipeline.exec();
    const failed = results.find(([error, result]) => error || Number(result) < 0);
    if (failed) throw failed[0] || new Error('Unable to move a steady-state job into its delivery window');
  }
}

function startPods(queue) {
  return Array.from({ length: PODS }, () => {
    const child = fork(__filename, ['pod', queue], { stdio: ['ignore', 'inherit', 'inherit', 'ipc'] });
    const pod = { child, progress: 0, result: null, warnings: 0 };
    activePods.add(pod);
    child.on('error', (error) => { pod.failure = error.message; });
    child.on('exit', (code, signal) => {
      pod.exited = true;
      pod.exitCode = code;
      pod.signal = signal;
      activePods.delete(pod);
    });
    child.on('message', (m) => {
      if (m.progress !== undefined) pod.progress = m.progress;
      if (m.warn) {
        pod.warnings += 1;
        if (pod.warnings <= 5) console.log(`  [pod ${child.pid}] ${m.warn}`);
      }
      if (m.done) pod.result = m;
    });
    return pod;
  });
}

async function stopPods(pods) {
  assertPodsHealthy(pods);
  for (const pod of pods) {
    pod.stopping = true;
    pod.child.send('stop', (error) => { if (error) pod.failure = error.message; });
  }
  const deadline = Date.now() + 30000;
  while (pods.some((pod) => !pod.result)) {
    assertPodsHealthy(pods);
    if (Date.now() >= deadline) throw new Error('Timed out waiting for workers to stop');
    await sleep(100);
  }
  assertPodsHealthy(pods);
  return pods.map((pod) => pod.result);
}

async function terminatePods() {
  await Promise.all([...activePods].map((pod) => new Promise((resolve, reject) => {
    const child = pod.child;
    const timer = setTimeout(() => {
      child.kill('SIGKILL');
      const finalTimer = setTimeout(() => reject(new Error(`Unable to stop worker ${child.pid}`)), 5000);
      child.once('exit', () => clearTimeout(finalTimer));
    }, 5000);
    child.once('exit', () => { clearTimeout(timer); resolve(); });
    child.kill('SIGTERM');
  })));
}

async function claimLatency(queue, label, claimedIds = new Set()) {
  const samples = [];
  for (let i = 0; i < 200; i += 1) {
    const t = process.hrtime.bigint();
    const r = await store.claim(queue, 10, 300000);
    if (r.jobs.length) {
      const pipeline = client.pipeline();
      for (const job of r.jobs) pipeline.redkernJobs1(keyBase(queue), 'ack', job.id, job.token);
      const results = await pipeline.exec();
      const failed = results.find(([error, result]) => error || result !== 'ok');
      if (failed) throw failed[0] || new Error('Unable to acknowledge a benchmark job');
      for (const job of r.jobs) claimedIds.add(job.id);
    }
    samples.push(Number(process.hrtime.bigint() - t) / 1e6);
  }
  const s = summary(samples);
  console.log(`  claim(10)+ack latency ${label}: p50 ${s.p50.toFixed(2)} ms, p99 ${s.p99.toFixed(2)} ms`);
  return s;
}

async function main() {
  const report = {};
  console.log(`redkern jobs load test: ${TOTAL.toLocaleString('en')} jobs, ${PODS} pods, concurrency ${CONCURRENCY}, batch ${BATCH}`);
  const baseline = await memory();

  try {
  // ---- small-queue claim latency for comparison
  const small = newQueue('load-small');
  await load(small, 2000, () => ({ delayMs: 0 }));
  report.claimSmall = await claimLatency(small, 'at 2 000 jobs');
  await clearQueue(small);

  // ---- Phase A: steady state with 1M jobs in the queue
  const queueA = newQueue('load-a');
  const steadyJobs = STEADY_RATE * STEADY_SECONDS;
  const farJobs = TOTAL - steadyJobs;
  console.log(`\nPhase A: ${farJobs.toLocaleString('en')} future jobs + ${steadyJobs.toLocaleString('en')} due at ${STEADY_RATE}/s for ${STEADY_SECONDS} s`);
  const now = Date.now();
  const loadSeconds = await load(queueA, TOTAL, (i) => (i < steadyJobs
    ? { atMs: now + 3600000 }
    : { atMs: now + 3600000 + (i % 86400) * 1000 }));
  const loaded = await memory();
  report.scheduleRate = Math.round(TOTAL / loadSeconds);
  report.bytesPerJob = Math.round((loaded - baseline) / TOTAL);
  report.memoryAt1M = loaded - baseline;
  const sample = encode(msg(1), { maxBytes: 65536, createdAt: Date.now() }).data;
  report.msgBytes = Buffer.byteLength(sample);
  console.log(`  scheduled in ${loadSeconds.toFixed(1)} s = ${report.scheduleRate.toLocaleString('en')} jobs/s`);
  console.log(`  Redis memory ${mb(report.memoryAt1M)} = ${report.bytesPerJob} bytes/job (msg ${report.msgBytes} bytes, 1 tag)`);
  const stats = await store.stats(queueA);
  console.log(`  stats: scheduled ${stats.scheduled.toLocaleString('en')}, ready ${stats.ready}`);

  // tag cancel at 1M: 5 jobs per tag
  const t0 = Date.now();
  let cancelled = 0;
  for (let r = 0; r < 100; r += 1) cancelled += (await store.cancelTag(queueA, `rider:r-${TAGS - 1 - r}`, 500)).removed;
  report.tagCancelMs = (Date.now() - t0) / 100;
  console.log(`  cancel by tag at 1M: ${cancelled} jobs from 100 tags, ${report.tagCancelMs.toFixed(2)} ms per tag`);
  const cancelledSteady = new Set();
  for (let i = 0; i < steadyJobs; i += 1) if (i % TAGS >= TAGS - 100) cancelledSteady.add(i);

  const steadyStart = Date.now() + 20000;
  await scheduleSteadyWindow(queueA, steadyJobs, STEADY_RATE, steadyStart, cancelledSteady);
  const pods = startPods(queueA);
  const waitMs = steadyStart - Date.now();
  console.log(`  ${PODS} worker pods started, steady window opens in ${(waitMs / 1000).toFixed(0)} s`);
  await sleep(Math.max(0, waitMs));
  const memSamples = [];
  const lagSamples = [];
  const end = steadyStart + STEADY_SECONDS * 1000 + 5000;
  while (Date.now() < end) {
    await sleep(5000);
    assertPodsHealthy(pods);
    const s = await store.stats(queueA);
    const lag = s.oldestDueAt !== null && s.oldestDueAt <= s.now ? s.now - s.oldestDueAt : 0;
    lagSamples.push(lag);
    memSamples.push(await memory());
    const delivered = pods.reduce((a, p) => a + p.progress, 0);
    console.log(`  t+${Math.round((Date.now() - steadyStart) / 1000)} s: delivered ${delivered.toLocaleString('en')}, queue lag ${lag} ms, processing ${s.processing}`);
  }
  const resultsA = await stopPods(pods);
  const excludedSteady = new Set([...cancelledSteady].map((i) => `review:${100000000 + i}`));
  const onceA = checkOnce(resultsA, steadyJobs, excludedSteady);
  const lagA = summary(resultsA.flatMap((r) => r.lags));
  const steadySeconds = steadyDuration(resultsA, steadyStart, STEADY_SECONDS);
  report.steady = { ...onceA, seconds: steadySeconds, rate: onceA.unique / steadySeconds, lagMs: lagA, perPod: resultsA.map((r) => r.ids.length) };
  console.log(`  delivered ${onceA.unique.toLocaleString('en')} of ${(steadyJobs - cancelledSteady.size).toLocaleString('en')}, duplicates ${onceA.duplicates}, per pod ${report.steady.perPod.join('/')}`);
  console.log(`  delivery lag: p50 ${lagA.p50} ms, p95 ${lagA.p95} ms, p99 ${lagA.p99} ms, max ${lagA.max} ms`);
  assertDelivery('Steady-state', onceA);
  if (report.steady.rate < STEADY_RATE) {
    throw new Error(`Steady-state acceptance failed: ${onceA.unique}/${steadyJobs - cancelledSteady.size} unique jobs at ${report.steady.rate}/${STEADY_RATE} jobs/s`);
  }
  await clearQueue(queueA);
  if (process.env.STEADY_ONLY === '1') {
    console.log(`\nREPORT ${JSON.stringify(report)}`);
    return;
  }

  // ---- Phase B: drain 1M due jobs
  const queueB = newQueue('load-b');
  console.log(`\nPhase B: drain ${TOTAL.toLocaleString('en')} jobs due now`);
  const past = Date.now() - 1000;
  await load(queueB, TOTAL, () => ({ atMs: past }));
  const latencyIds = new Set();
  report.claimAt1M = await claimLatency(queueB, `at ${TOTAL.toLocaleString('en')} due jobs`, latencyIds);
  const podsB = startPods(queueB);
  const tB = Date.now();
  let last = 0;
  for (;;) {
    await sleep(5000);
    assertPodsHealthy(podsB);
    if (Date.now() - tB > DRAIN_TIMEOUT_MS) throw new Error(`Drain timed out after ${DRAIN_TIMEOUT_MS} ms`);
    const s = await store.stats(queueB);
    const delivered = podsB.reduce((a, p) => a + p.progress, 0);
    console.log(`  t+${Math.round((Date.now() - tB) / 1000)} s: delivered ${delivered.toLocaleString('en')} (${Math.round((delivered - last) / 5).toLocaleString('en')}/s), left ${s.scheduled.toLocaleString('en')}, processing ${s.processing}`);
    last = delivered;
    if (s.scheduled === 0 && s.processing === 0) break;
  }
  const drainSeconds = (Date.now() - tB) / 1000;
  const resultsB = await stopPods(podsB);
  const onceB = checkOnce(resultsB, TOTAL, latencyIds);
  report.drain = { seconds: drainSeconds, rate: Math.round(onceB.unique / drainSeconds), latencyAcknowledged: latencyIds.size, ...onceB, perPod: resultsB.map((r) => r.ids.length) };
  await clearQueue(queueB);
  const after = await memory();
  report.memoryAfterDrain = after - baseline;
  console.log(`  drained in ${drainSeconds.toFixed(0)} s = ${report.drain.rate.toLocaleString('en')} jobs/s, duplicates ${onceB.duplicates}, missing ${onceB.missing}, per pod ${report.drain.perPod.join('/')}`);
  console.log(`  Redis memory after drain: ${mb(report.memoryAfterDrain)} above baseline`);

  assertDelivery('Drain', onceB);
  console.log(`\nREPORT ${JSON.stringify(report)}`);
  } finally {
    try {
      await terminatePods();
      for (const queue of runQueues) await clearQueue(queue);
    } finally {
      if (client.status === 'ready') await client.quit();
      else client.disconnect();
    }
  }
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
