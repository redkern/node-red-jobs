'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createVirtualClock } = require('@redkern/node-red-kit/testing');
const { encode, decode } = require('../../lib/codec.js');
const util = require('../../lib/util.js');
const { createMetrics } = require('../../lib/metrics.js');
const { createWorker } = require('../../lib/worker.js');
const { createFakeJobs } = require('../../testing.js');

const getProp = (msg, path) => path.split('.').reduce((o, k) => (o == null ? undefined : o[k]), msg);
const silent = { warn() {}, error() {}, debug() {} };
const manualTimers = { setTimeout: () => 0, clearTimeout: () => {} };

test('JOB-Q-4 codec keeps msg, buffers and trace; drops req, res, functions and cycles', () => {
  const msg = { _msgid: 'm1', payload: { a: 1, when: new Date(0) }, buf: Buffer.from([1, 2, 3]), req: {}, res: {}, fn() {}, traceparent: '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01' };
  msg.self = msg;
  const { data, dropped, trace } = encode(msg, { maxBytes: 65536, createdAt: 5 });
  assert.deepEqual(dropped.sort(), ['fn', 'req', 'res', 'self'].sort());
  assert.equal(trace.traceparent, msg.traceparent);
  const back = decode(data);
  assert.deepEqual(back.msg.payload, { a: 1, when: '1970-01-01T00:00:00.000Z' });
  assert.ok(Buffer.isBuffer(back.msg.buf));
  assert.deepEqual([...back.msg.buf], [1, 2, 3]);
  assert.equal(back.msg._msgid, undefined);
  assert.equal(back.createdAt, 5);
});

test('JOB-Q-4 codec: over maxMsgBytes is JOB_TOO_LARGE; msg.redkern.jobs is not stored', () => {
  assert.throws(() => encode({ payload: 'x'.repeat(2000) }, { maxBytes: 1000, createdAt: 0 }), { code: 'JOB_TOO_LARGE' });
  const { data } = encode({ redkern: { jobs: { jobId: 'old' }, scheduler: { nextOpenAt: 1 } } }, { maxBytes: 1000, createdAt: 0 });
  assert.deepEqual(decode(data).msg.redkern, { scheduler: { nextOpenAt: 1 } });
});

test('JOB-Q-5 templates, ids and tags', () => {
  const msg = { payload: { tripId: 42, riderId: 'r7' } };
  assert.equal(util.renderTemplate('review:{{payload.tripId}}', msg, getProp), 'review:42');
  assert.throws(() => util.renderTemplate('x:{{payload.missing}}', msg, getProp), { code: 'JOB_TEMPLATE_MISSING' });
  assert.throws(() => util.checkId('x'.repeat(201)), { code: 'JOB_ID_INVALID' });
  assert.throws(() => util.checkTag('a{b}'), { code: 'JOB_TAG_INVALID' });
});

test('JOB-SCH-1 delay units and absolute time', () => {
  assert.equal(util.toMs(2, 'h'), 7200000);
  assert.equal(util.toMs('1.5', 'min'), 90000);
  assert.throws(() => util.toMs(-1, 's'), { code: 'JOB_TIME_INVALID' });
  assert.equal(util.toEpochMs('2026-11-24T08:00:00Z'), Date.parse('2026-11-24T08:00:00Z'));
  assert.equal(util.toEpochMs('1795000000000'), 1795000000000);
  assert.throws(() => util.toEpochMs('tomorrow'), { code: 'JOB_TIME_INVALID' });
});

test('JOB-WRK-4 retry delay is full jitter and capped', () => {
  for (let attempt = 1; attempt <= 10; attempt += 1) {
    const ms = util.retryDelayMs(attempt, { initialMs: 30000, maxMs: 1800000 });
    assert.ok(ms >= 0 && ms <= Math.min(1800000, 30000 * 2 ** (attempt - 1)));
  }
});

test('JOB-MET-1 metrics render Prometheus text', () => {
  const m = createMetrics();
  m.inc('redkern_jobs_scheduled_total', { queue: 'q', result: 'new' }, 3);
  m.inc('redkern_jobs_dead_total', { queue: 'q', reason: 'expired' });
  m.setQueueGauges('q', { now: 10000, oldestDueAt: 7000, scheduled: 5, processing: 2 });
  const text = m.render();
  assert.match(text, /redkern_jobs_scheduled_total\{queue="q",result="new"\} 3/);
  assert.match(text, /redkern_jobs_dead_total\{queue="q",reason="expired"\} 1/);
  assert.match(text, /redkern_jobs_due_lag_seconds\{queue="q"\} 3/);
  m.setQueueGauges('q', null);
  assert.doesNotMatch(m.render(), /redkern_jobs_scheduled\{/);
});

function harness(options = {}) {
  const clock = createVirtualClock(Date.parse('2026-11-23T20:00:00Z'));
  const jobs = createFakeJobs({ clock });
  const due = [];
  const dead = [];
  const worker = createWorker({
    store: jobs.store,
    queue: 'q',
    options: { pollMs: 1000, batchSize: 10, visibilityMs: 300000, concurrency: 10, completion: 'ack', maxAttempts: 5, retryInitialMs: 30000, retryMaxMs: 1800000, ...options },
    metrics: createMetrics(),
    log: silent,
    timers: manualTimers,
    deliver: (job, decoded) => due.push({ job, msg: decoded.msg }),
    deadLetter: (job, msg, reason) => dead.push({ job, msg, reason })
  });
  worker.start();
  return { clock, store: jobs.store, worker, due, dead };
}

const schedule = (store, id, extra) => store.schedule('q', { id, delayMs: 0, ttlMs: 0, data: encode({ payload: id }, { maxBytes: 65536, createdAt: 0 }).data, tags: [], onExists: 'replace', ...extra });

test('JOB-NFR-3 "push in 2 h" runs in milliseconds with the virtual clock', async () => {
  const h = harness();
  await schedule(h.store, 'review:42', { delayMs: 2 * 3600000 });
  await h.worker.tick();
  assert.equal(h.due.length, 0);
  h.clock.advance(2 * 3600000 - 1);
  await h.worker.tick();
  assert.equal(h.due.length, 0);
  h.clock.advance(1);
  await h.worker.tick();
  assert.equal(h.due.length, 1);
  assert.equal(h.due[0].msg.payload, 'review:42');
  h.worker.stop();
});

test('JOB-INT-1 quiet hours: 22:30 msg with nextOpenAt 08:00 + jitter fires at 08:00..08:00+jitter', async () => {
  const h = harness();
  h.clock.set(Date.parse('2026-11-23T22:30:00+02:00'));
  const nextOpenAt = Date.parse('2026-11-24T08:00:00+02:00');
  const jitter = Math.floor(Math.random() * 60001);
  await schedule(h.store, 'promo:1', { atMs: nextOpenAt + jitter });
  h.clock.set(nextOpenAt - 1);
  await h.worker.tick();
  assert.equal(h.due.length, 0);
  h.clock.set(nextOpenAt + 60000);
  await h.worker.tick();
  assert.equal(h.due.length, 1);
  assert.ok(h.due[0].job.dueAt >= nextOpenAt && h.due[0].job.dueAt <= nextOpenAt + 60000);
  h.worker.stop();
});

test('JOB-SCH-3 job at 01:00 with ttl 6 h, queue paused until 08:00 → dead with expired', async () => {
  const h = harness();
  h.clock.set(Date.parse('2026-11-24T00:00:00Z'));
  await schedule(h.store, 'late', { atMs: Date.parse('2026-11-24T01:00:00Z'), ttlMs: 6 * 3600000 });
  await h.store.setPaused('q', true);
  h.clock.set(Date.parse('2026-11-24T08:00:00Z'));
  await h.worker.tick();
  assert.equal(h.due.length + h.dead.length, 0);
  await h.store.setPaused('q', false);
  await h.worker.tick();
  assert.equal(h.due.length, 0);
  assert.equal(h.dead.length, 1);
  assert.equal(h.dead[0].reason, 'expired');
  assert.equal(await h.store.get('q', 'late'), null);
  h.worker.stop();
});

test('JOB-WRK-5 nack 5 times → dead with max_attempts and gone from the store', async () => {
  const h = harness();
  await schedule(h.store, 'n');
  for (let attempt = 1; attempt <= 5; attempt += 1) {
    await h.worker.tick();
    const { job, msg } = h.due.pop();
    assert.equal(job.attempts, attempt);
    await h.worker.complete(job, 'nack', { msg });
    h.clock.advance(1800000);
  }
  assert.equal(h.dead.length, 1);
  assert.equal(h.dead[0].reason, 'max_attempts');
  assert.equal(await h.store.get('q', 'n'), null);
  h.worker.stop();
});

test('JOB-WRK-2/3 concurrency caps claims; completion auto acks on send', async () => {
  const h = harness({ concurrency: 3 });
  for (let i = 0; i < 10; i += 1) await schedule(h.store, `c${i}`);
  await h.worker.tick();
  assert.equal(h.due.length, 3);
  await h.worker.tick();
  assert.equal(h.due.length, 3, 'no claims while full');
  await h.worker.complete(h.due[0].job, 'ack');
  await h.worker.tick();
  assert.equal(h.due.length, 4);
  h.worker.stop();

  const auto = harness({ completion: 'auto' });
  await schedule(auto.store, 'a');
  await auto.worker.tick();
  assert.equal(auto.due.length, 1);
  const stats = await auto.store.stats('q');
  assert.equal(stats.scheduled + stats.processing, 0);
  auto.worker.stop();
});
