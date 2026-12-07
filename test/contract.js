'use strict';

// One contract, two stores: memory (virtual clock) and Redis (real TIME).
// `ctx.advance(ms)` moves the memory clock or sleeps for Redis.

const assert = require('node:assert/strict');

function job(id, extra = {}) {
  return { id, delayMs: 0, ttlMs: 0, data: JSON.stringify({ v: 1, msg: { payload: id } }), tags: [], onExists: 'replace', ...extra };
}

function defineContract(test, setup) {
  let ctx;
  let queueSeq = 0;
  const qname = () => `t${process.pid}-${Date.now()}-${++queueSeq}`;

  test.beforeEach(async () => { ctx = await setup(); });
  test.afterEach(async () => { await ctx.close?.(); });

  test('JOB-Q-1 schedule then claim a due job once', async () => {
    const q = qname();
    const r = await ctx.store.schedule(q, job('a'));
    assert.equal(r.result, 'new');
    const first = await ctx.store.claim(q, 10, 60000);
    assert.equal(first.jobs.length, 1);
    assert.equal(first.jobs[0].id, 'a');
    assert.equal(first.jobs[0].attempts, 1);
    const second = await ctx.store.claim(q, 10, 60000);
    assert.equal(second.jobs.length, 0);
    assert.equal(await ctx.store.ack(q, 'a', first.jobs[0].token), 'ok');
    const stats = await ctx.store.stats(q);
    assert.equal(stats.scheduled + stats.processing, 0);
  });

  test('JOB-SCH-1 future job is not claimed early and reports nextInMs', async () => {
    const q = qname();
    await ctx.store.schedule(q, job('later', { delayMs: 300 }));
    const early = await ctx.store.claim(q, 10, 60000);
    assert.equal(early.jobs.length, 0);
    assert.ok(early.nextInMs > 0 && early.nextInMs <= 300);
    await ctx.advance(350);
    const due = await ctx.store.claim(q, 10, 60000);
    assert.equal(due.jobs.length, 1);
  });

  test('JOB-SCH-1 time in the past means now', async () => {
    const q = qname();
    const r = await ctx.store.schedule(q, job('past', { atMs: 1000 }));
    assert.ok(r.dueAt >= r.now);
    assert.equal((await ctx.store.claim(q, 10, 60000)).jobs.length, 1);
  });

  test('JOB-SCH-2 onExists replace, keep, error', async () => {
    const q = qname();
    await ctx.store.schedule(q, job('x', { delayMs: 100000 }));
    const replaced = await ctx.store.schedule(q, job('x', { delayMs: 0 }));
    assert.equal(replaced.result, 'replaced');
    const kept = await ctx.store.schedule(q, job('x', { delayMs: 900000, onExists: 'keep' }));
    assert.equal(kept.result, 'kept');
    const err = await ctx.store.schedule(q, job('x', { onExists: 'error' }));
    assert.equal(err.result, 'exists');
    const stats = await ctx.store.stats(q);
    assert.equal(stats.scheduled, 1);
    assert.equal(stats.ready, 1);
  });

  test('JOB-SCH-2 replace of an in-flight job waits for its ack', async () => {
    const q = qname();
    await ctx.store.schedule(q, job('r'));
    const [claimed] = (await ctx.store.claim(q, 1, 60000)).jobs;
    const r = await ctx.store.schedule(q, job('r', { data: '{"v":1,"msg":{"payload":"second"}}' }));
    assert.equal(r.result, 'replaced');
    assert.equal(r.deferred, true);
    assert.equal((await ctx.store.claim(q, 10, 60000)).jobs.length, 0);
    assert.equal(await ctx.store.ack(q, 'r', claimed.token), 'ok');
    const [next] = (await ctx.store.claim(q, 10, 60000)).jobs;
    assert.equal(next.id, 'r');
    assert.equal(next.attempts, 1);
    assert.match(next.data, /second/);
  });

  test('JOB-SCH-4/5 cancel by id and by tag', async () => {
    const q = qname();
    await ctx.store.schedule(q, job('a', { delayMs: 100000, tags: ['rider:1'] }));
    await ctx.store.schedule(q, job('b', { delayMs: 100000, tags: ['rider:1', 'campaign:7'] }));
    await ctx.store.schedule(q, job('c', { delayMs: 100000, tags: ['rider:2'] }));
    assert.equal(await ctx.store.cancel(q, 'c'), 1);
    assert.equal(await ctx.store.cancel(q, 'c'), 0);
    const tagged = await ctx.store.byTag(q, 'rider:1', 10);
    assert.deepEqual(tagged.ids, ['a', 'b']);
    let removed = 0;
    let more = true;
    while (more) {
      const r = await ctx.store.cancelTag(q, 'rider:1', 1);
      removed += r.removed;
      more = r.more;
    }
    assert.equal(removed, 2);
    assert.equal((await ctx.store.stats(q)).scheduled, 0);
    assert.equal((await ctx.store.byTag(q, 'campaign:7', 10)).total, 0);
  });

  test('JOB-SCH-5 cancelled in-flight job: ack passes, nack does not requeue', async () => {
    const q = qname();
    await ctx.store.schedule(q, job('a', { tags: ['t'] }));
    await ctx.store.schedule(q, job('b', { tags: ['t'] }));
    const claimed = (await ctx.store.claim(q, 10, 60000)).jobs;
    assert.equal((await ctx.store.cancelTag(q, 't', 500)).removed, 2);
    const a = claimed.find((j) => j.id === 'a');
    const b = claimed.find((j) => j.id === 'b');
    assert.equal((await ctx.store.get(q, 'a')).state, 'cancelled');
    assert.equal(await ctx.store.ack(q, 'a', a.token), 'ok');
    assert.equal(await ctx.store.nack(q, 'b', b.token, 0), 'cancelled');
    const stats = await ctx.store.stats(q);
    assert.equal(stats.scheduled + stats.processing, 0);
  });

  test('cancel by tag preserves an in-flight replacement with different tags', async () => {
    const q = qname();
    await ctx.store.schedule(q, job('a', { tags: ['old', 'shared'] }));
    const [running] = (await ctx.store.claim(q, 1, 60000)).jobs;
    await ctx.store.schedule(q, job('a', { tags: ['new', 'shared'], data: '{"v":1,"msg":{"payload":"replacement"}}' }));
    assert.equal((await ctx.store.cancelTag(q, 'old', 500)).removed, 1);
    assert.deepEqual((await ctx.store.byTag(q, 'shared', 10)).ids, ['a']);
    assert.deepEqual((await ctx.store.byTag(q, 'new', 10)).ids, ['a']);
    assert.equal(await ctx.store.ack(q, 'a', running.token), 'ok');
    const [replacement] = (await ctx.store.claim(q, 1, 60000)).jobs;
    assert.match(replacement.data, /replacement/);
    assert.deepEqual(replacement.tags, ['new', 'shared']);
  });

  test('cancel by replacement tag leaves the running job intact', async () => {
    const q = qname();
    await ctx.store.schedule(q, job('a', { tags: ['old', 'shared'] }));
    const [running] = (await ctx.store.claim(q, 1, 60000)).jobs;
    await ctx.store.schedule(q, job('a', { tags: ['new', 'shared'] }));
    assert.equal((await ctx.store.cancelTag(q, 'new', 500)).removed, 1);
    assert.deepEqual((await ctx.store.byTag(q, 'shared', 10)).ids, ['a']);
    assert.equal((await ctx.store.get(q, 'a')).state, 'processing');
    assert.equal(await ctx.store.ack(q, 'a', running.token), 'ok');
    assert.equal((await ctx.store.claim(q, 1, 60000)).jobs.length, 0);
  });

  test('cancel by a shared tag removes both the running job and replacement', async () => {
    const q = qname();
    await ctx.store.schedule(q, job('a', { tags: ['old', 'shared'] }));
    const [running] = (await ctx.store.claim(q, 1, 60000)).jobs;
    await ctx.store.schedule(q, job('a', { tags: ['new', 'shared'] }));
    assert.equal((await ctx.store.cancelTag(q, 'shared', 500)).removed, 1);
    assert.equal((await ctx.store.byTag(q, 'new', 10)).total, 0);
    assert.equal(await ctx.store.ack(q, 'a', running.token), 'ok');
    assert.equal((await ctx.store.claim(q, 1, 60000)).jobs.length, 0);
  });

  test('JOB-WRK-4 nack returns with attempt + 1 after the delay; stale token conflicts', async () => {
    const q = qname();
    await ctx.store.schedule(q, job('n'));
    const [first] = (await ctx.store.claim(q, 1, 60000)).jobs;
    assert.equal(await ctx.store.nack(q, 'n', first.token, 200), 'ok');
    assert.equal(await ctx.store.ack(q, 'n', first.token), 'conflict');
    assert.equal((await ctx.store.claim(q, 1, 60000)).jobs.length, 0);
    await ctx.advance(250);
    const [second] = (await ctx.store.claim(q, 1, 60000)).jobs;
    assert.equal(second.attempts, 2);
    assert.equal(await ctx.store.dead(q, 'n', second.token), 'ok');
    const stats = await ctx.store.stats(q);
    assert.equal(stats.dead24h, 1);
    assert.equal(stats.scheduled + stats.processing, 0);
  });

  test('JOB-WRK-6 visibility timeout returns the job with attempt + 1', async () => {
    const q = qname();
    await ctx.store.schedule(q, job('v'));
    const [first] = (await ctx.store.claim(q, 1, 200)).jobs;
    await ctx.advance(250);
    const [again] = (await ctx.store.claim(q, 1, 200)).jobs;
    assert.equal(again.id, 'v');
    assert.equal(again.attempts, 2);
    assert.equal(await ctx.store.ack(q, 'v', first.token), 'conflict');
    assert.equal(await ctx.store.ack(q, 'v', again.token), 'ok');
  });

  test('JOB-SCH-3 expiresAt is dueAt + ttl and travels with the job', async () => {
    const q = qname();
    const r = await ctx.store.schedule(q, job('e', { delayMs: 100, ttlMs: 5000 }));
    assert.equal(r.expiresAt, r.dueAt + 5000);
    await ctx.advance(150);
    const [claimed] = (await ctx.store.claim(q, 1, 60000)).jobs;
    assert.equal(claimed.expiresAt, r.expiresAt);
  });

  test('JOB-WRK-7 pause stops claims, jobs stay', async () => {
    const q = qname();
    await ctx.store.schedule(q, job('p'));
    await ctx.store.setPaused(q, true);
    const paused = await ctx.store.claim(q, 10, 60000);
    assert.equal(paused.paused, true);
    assert.equal(paused.jobs.length, 0);
    assert.equal((await ctx.store.stats(q)).paused, true);
    await ctx.store.setPaused(q, false);
    assert.equal((await ctx.store.claim(q, 10, 60000)).jobs.length, 1);
  });

  test('JOB-UI-2 stats, histogram, get, run-now, reschedule', async () => {
    const q = qname();
    await ctx.store.schedule(q, job('h1', { delayMs: 1000, tags: ['k'] }));
    await ctx.store.schedule(q, job('h2', { delayMs: 3.5 * 3600000 }));
    const h = await ctx.store.histogram(q, 3600000, 12);
    assert.equal(h.counts.length, 12);
    assert.equal(h.counts[0], 1);
    assert.equal(h.counts[3], 1);
    const got = await ctx.store.get(q, 'h1');
    assert.equal(got.state, 'scheduled');
    assert.deepEqual(got.tags, ['k']);
    assert.match(got.data, /h1/);
    assert.equal(await ctx.store.get(q, 'missing'), null);
    assert.ok((await ctx.store.runNow(q, 'h1')) > 0);
    assert.equal((await ctx.store.stats(q)).ready, 1);
    const moved = await ctx.store.reschedule(q, 'h2', got.now + 7200000);
    assert.ok(moved >= got.now + 7200000);
    assert.equal(await ctx.store.runNow(q, 'missing'), null);
    const s = await ctx.store.stats(q);
    assert.ok(s.oldestDueAt <= s.now);
  });

  test('JOB-NFR-1 claim batch respects n', async () => {
    const q = qname();
    for (let i = 0; i < 25; i += 1) await ctx.store.schedule(q, job(`j${i}`));
    const r = await ctx.store.claim(q, 10, 60000);
    assert.equal(r.jobs.length, 10);
    assert.equal((await ctx.store.stats(q)).processing, 10);
  });
}

module.exports = { defineContract, job };
