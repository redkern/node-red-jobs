'use strict';

// TZ acceptance criteria on real Redis, three "pods" = three clients + workers.

const test = require('node:test');
const assert = require('node:assert/strict');
const Redis = require('ioredis');
const { createCoord } = require('@redkern/node-red-kit/redis');
const { createRedisStore } = require('../../lib/store-redis.js');
const { createWorker } = require('../../lib/worker.js');
const { createMetrics } = require('../../lib/metrics.js');
const { keyBase } = require('../../lib/keys.js');
const { encode } = require('../../lib/codec.js');

const url = process.env.REDIS_URL || 'redis://127.0.0.1:6379/13';
const silent = { warn() {}, error() {}, debug() {} };
let seq = 0;
const clients = new Set();

function pods(n) {
  return Array.from({ length: n }, () => {
    const client = new Redis(url);
    clients.add(client);
    return { client, store: createRedisStore(client) };
  });
}

test.after(() => {
  for (const client of clients) client.disconnect();
});

function data(payload) {
  return encode({ payload }, { maxBytes: 65536, createdAt: Date.now() }).data;
}

function startWorker(pod, queue, options, onDue, onDead = () => {}) {
  const worker = createWorker({
    store: pod.store,
    queue,
    options: { pollMs: 50, batchSize: 10, visibilityMs: 60000, concurrency: 50, completion: 'ack', maxAttempts: 5, retryInitialMs: 0, retryMaxMs: 0, ...options },
    metrics: createMetrics(),
    log: silent,
    deliver: (job, decoded) => onDue(job, decoded, worker),
    deadLetter: onDead
  });
  worker.start();
  return worker;
}

async function closeAll(list) {
  for (const pod of list) {
    clients.delete(pod.client);
    if (pod.client.status === 'ready') await pod.client.quit();
    else pod.client.disconnect();
  }
}

test('3 pods, 10 000 jobs with one dueAt: each delivered exactly once within 60 s at concurrency 50', { timeout: 90000 }, async (t) => {
  const queue = `acc-${process.pid}-${++seq}`;
  const list = pods(3);
  const dueAt = Date.now() + 1500;
  const pipeline = list[0].client.pipeline();
  for (let i = 0; i < 10000; i += 1) {
    pipeline.redkernJobs1(keyBase(queue), 'schedule', JSON.stringify({ id: `j${i}`, atMs: dueAt, ttlMs: 0, data: data(i), tags: [] }), 'replace');
  }
  await pipeline.exec();
  const seen = new Map();
  const perPod = [0, 0, 0];
  let finishedAt = 0;
  const started = Date.now();
  let resolveDrained;
  let rejectDrained;
  const drained = new Promise((resolve, reject) => {
    resolveDrained = resolve;
    rejectDrained = reject;
  });
  let acked = 0;
  const workers = list.map((pod, index) => startWorker(pod, queue, {}, (job, _decoded, worker) => {
    seen.set(job.id, (seen.get(job.id) || 0) + 1);
    perPod[index] += 1;
    setImmediate(() => {
      worker.complete(job, 'ack').then(() => {
        acked += 1;
        if (seen.size === 10000 && acked >= 10000 && !finishedAt) {
          finishedAt = Date.now();
          resolveDrained();
        }
      }, rejectDrained);
    });
  }));
  await drained;
  for (const worker of workers) worker.stop();
  assert.equal(seen.size, 10000);
  assert.ok([...seen.values()].every((count) => count === 1), 'a job was delivered twice');
  assert.ok(perPod.every((count) => count > 0), `work not shared: ${perPod}`);
  const elapsed = finishedAt - started;
  assert.ok(elapsed < 60000, `took ${elapsed} ms`);
  const stats = await list[0].store.stats(queue);
  assert.equal(stats.scheduled + stats.processing, 0);
  t.diagnostic(`10k jobs in ${elapsed} ms, per pod ${perPod.join('/')}`);
  await closeAll(list);
});

test('a killed pod with 50 jobs in flight: after visibility they run on other pods with attempt 2', { timeout: 30000 }, async () => {
  const queue = `acc-${process.pid}-${++seq}`;
  const list = pods(3);
  for (let i = 0; i < 50; i += 1) await list[0].store.schedule(queue, { id: `k${i}`, delayMs: 0, ttlMs: 0, data: data(i), tags: [], onExists: 'replace' });
  const claimed = await list[0].store.claim(queue, 50, 1000); // pod 0 takes them and dies
  assert.equal(claimed.jobs.length, 50);
  await list[0].client.disconnect();
  const got = new Map();
  await new Promise((resolve) => {
    const workers = list.slice(1).map((pod) => startWorker(pod, queue, { visibilityMs: 1000 }, (job, _d, worker) => {
      got.set(job.id, job.attempts);
      worker.complete(job, 'ack').then(() => {
        if (got.size === 50) {
          for (const w of workers) w.stop();
          resolve();
        }
      });
    }));
  });
  assert.ok([...got.values()].every((attempt) => attempt === 2));
  await closeAll(list.slice(1));
});

test('restart of all pods loses no job', { timeout: 30000 }, async () => {
  const queue = `acc-${process.pid}-${++seq}`;
  let list = pods(3);
  for (let i = 0; i < 200; i += 1) await list[i % 3].store.schedule(queue, { id: `r${i}`, delayMs: 800, ttlMs: 0, data: data(i), tags: [], onExists: 'replace' });
  const first = list.map((pod) => startWorker(pod, queue, {}, () => {}));
  for (const w of first) w.stop();
  await closeAll(list);
  list = pods(3);
  const got = new Set();
  await new Promise((resolve) => {
    const workers = list.map((pod) => startWorker(pod, queue, {}, (job, _d, worker) => {
      got.add(job.id);
      worker.complete(job, 'ack').then(() => {
        if (got.size === 200) {
          for (const w of workers) w.stop();
          resolve();
        }
      });
    }));
  });
  assert.equal(got.size, 200);
  await closeAll(list);
});

test('keys keep the kit delayedQueue layout: kit stats read the same queue', async () => {
  const queue = `acc-${process.pid}-${++seq}`;
  const [pod] = pods(1);
  await pod.store.schedule(queue, { id: 'a', delayMs: 0, ttlMs: 0, data: data(1), tags: ['t'], onExists: 'replace' });
  await pod.store.schedule(queue, { id: 'b', delayMs: 60000, ttlMs: 0, data: data(2), tags: [], onExists: 'replace' });
  const kitQueue = createCoord(pod.client).delayedQueue(keyBase(queue), { visibilityMs: 1000 });
  assert.deepEqual(await kitQueue.stats(), { scheduled: 2, ready: 1, processing: 0 });
  const ttl = await pod.client.pttl(`${keyBase(queue)}:due`);
  assert.equal(ttl, -1, 'JOB-Q-2: job keys have no TTL');
  await closeAll([pod]);
});

test('tickLock gives the gauge sample to one pod per tick', async () => {
  const list = pods(3);
  const scheduledAt = Math.floor(Date.now() / 15000) * 15000;
  const tickQueue = `tick-${process.pid}-${Date.now()}`;
  const wins = await Promise.all(list.map((pod, i) => createCoord(pod.client).tickLock(`${keyBase(tickQueue)}:gauge`, { scheduledAt, ttlMs: 30000, token: `p${i}` })));
  assert.equal(wins.filter(Boolean).length, 1);
  await closeAll(list);
});
