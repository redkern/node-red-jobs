'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const helper = require('node-red-node-test-helper');
const Redis = require('ioredis');
const jobsNodes = require('../../nodes/jobs.js');

helper.init(require.resolve('node-red'));

const REDIS_PORT = Number(process.env.REDIS_PORT || 6379);
let seq = 0;

function flow(queueName, extra = {}) {
  return [
    { id: 'tab', type: 'tab' },
    { id: 'queuenode1', type: 'redkern-jobs-queue', queueName, redisHost: '127.0.0.1', redisPort: REDIS_PORT, redisDb: 14, visibilityMs: 2000, ttlMs: 0, maxAttempts: 2, retryInitialMs: 0, retryMaxMs: 0, maxMsgBytes: 1024, ...extra.queue },
    { id: 's', z: 'tab', type: 'redkern-jobs-schedule', queue: 'queuenode1', timeMode: 'delay', delay: '0', delayType: 'num', delayUnit: 'ms', idType: 'template', jobId: 'review:{{payload.tripId}}', onExists: 'replace', tags: ['rider:{{payload.riderId}}'], wires: [['sOut']], ...extra.schedule },
    { id: 'sOut', z: 'tab', type: 'helper' },
    { id: 'w', z: 'tab', type: 'redkern-jobs-worker', queue: 'queuenode1', pollMs: 100, batchSize: 10, concurrency: 10, completion: 'ack', wires: [['due'], ['dead']] },
    { id: 'due', z: 'tab', type: 'helper' },
    { id: 'dead', z: 'tab', type: 'helper' },
    { id: 'a', z: 'tab', type: 'redkern-jobs-ack', queue: 'queuenode1', action: 'msg' },
    { id: 'c', z: 'tab', type: 'redkern-jobs-cancel', queue: 'queuenode1', by: 'tag', tag: 'rider:{{payload.riderId}}', wires: [['cOut']] },
    { id: 'cOut', z: 'tab', type: 'helper' },
    { id: 'i', z: 'tab', type: 'redkern-jobs-inspect', queue: 'queuenode1', wires: [['iOut']] },
    { id: 'iOut', z: 'tab', type: 'helper' }
  ];
}

function next(node, event = 'input', timeoutMs = 5000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timeout waiting for ${node.id}`)), timeoutMs);
    node.once(event, (msg) => {
      clearTimeout(timer);
      resolve(msg);
    });
  });
}

async function started(id) {
  const node = helper.getNode(id);
  for (let i = 0; i < 100; i += 1) {
    if (node.jobsQueue?.started) return;
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error('queue did not start');
}

test.before(async () => {
  const client = new Redis({ port: REDIS_PORT, db: 14 });
  await client.flushdb();
  await client.quit();
  await new Promise((resolve) => helper.startServer(resolve));
});
test.after(async () => {
  await new Promise((resolve) => helper.stopServer(resolve));
});
test.afterEach(async () => {
  await helper.unload();
});

test('schedule → worker → ack: the same msg comes back once', async () => {
  const name = `nodes-${process.pid}-${++seq}`;
  await helper.load(jobsNodes, flow(name));
  await started('queuenode1');
  const due = next(helper.getNode('due'));
  const out = next(helper.getNode('sOut'));
  helper.getNode('s').receive({ payload: { tripId: 42, riderId: 7 }, topic: 'review', buf: Buffer.from('hi') });
  const scheduled = await out;
  assert.equal(scheduled.redkern.jobs.jobId, 'review:42');
  assert.equal(scheduled.redkern.jobs.result, 'new');
  assert.deepEqual(scheduled.redkern.jobs.tags, ['rider:7']);
  const msg = await due;
  assert.deepEqual(msg.payload, { tripId: 42, riderId: 7 });
  assert.equal(msg.topic, 'review');
  assert.ok(Buffer.isBuffer(msg.buf));
  assert.equal(msg.redkern.jobs.attempt, 1);
  helper.getNode('a').receive(msg);
  await new Promise((r) => setTimeout(r, 200));
  const inspected = next(helper.getNode('iOut'));
  helper.getNode('i').receive({});
  const stats = (await inspected).payload;
  assert.equal(stats.scheduled + stats.processing, 0);
});

test('nack on the last attempt goes to dead with max_attempts', async () => {
  const name = `nodes-${process.pid}-${++seq}`;
  await helper.load(jobsNodes, flow(name));
  await started('queuenode1');
  const dueNode = helper.getNode('due');
  helper.getNode('s').receive({ payload: { tripId: 1, riderId: 1 } });
  let msg = await next(dueNode);
  msg.redkern.jobs.action = 'nack';
  helper.getNode('a').receive(msg);
  msg = await next(dueNode);
  assert.equal(msg.redkern.jobs.attempt, 2);
  msg.redkern.jobs.action = 'nack';
  const dead = next(helper.getNode('dead'));
  helper.getNode('a').receive(msg);
  const d = await dead;
  assert.equal(d.redkern.jobs.reason, 'max_attempts');
  assert.deepEqual(d.payload, { tripId: 1, riderId: 1 });
});

test('cancel by tag removes the rider jobs; too large msg goes to catch', async () => {
  const name = `nodes-${process.pid}-${++seq}`;
  const f = flow(name, { schedule: { delay: '1', delayUnit: 'h' } });
  await helper.load(jobsNodes, f);
  await started('queuenode1');
  const sOut = helper.getNode('sOut');
  for (const tripId of [1, 2, 3]) {
    const p = next(sOut);
    helper.getNode('s').receive({ payload: { tripId, riderId: 9 } });
    await p;
  }
  const cancelled = next(helper.getNode('cOut'));
  helper.getNode('c').receive({ payload: { riderId: 9 } });
  assert.equal((await cancelled).redkern.jobs.cancelled, 3);

  const caught = new Promise((resolve) => helper.getNode('s').once('call:error', (call) => resolve(call.args[0])));
  helper.getNode('s').receive({ payload: { tripId: 5, riderId: 1, blob: 'x'.repeat(5000) } });
  const err = await caught;
  assert.match(String(err.message || err), /^JOB_TOO_LARGE/);
});

test('ttl: a job claimed after expiresAt goes to dead with expired', async () => {
  const name = `nodes-${process.pid}-${++seq}`;
  const f = flow(name, { queue: { ttlMs: 1000 }, schedule: { delay: '0' } });
  await helper.load(jobsNodes, f);
  await started('queuenode1');
  const paused = next(helper.getNode('iOut'));
  helper.getNode('i').receive({ control: 'pause' });
  await paused;
  const sOut = next(helper.getNode('sOut'));
  helper.getNode('s').receive({ payload: { tripId: 77, riderId: 1 } });
  await sOut;
  await new Promise((r) => setTimeout(r, 1300));
  const dead = next(helper.getNode('dead'));
  helper.getNode('i').receive({ control: 'resume' });
  const d = await dead;
  assert.equal(d.redkern.jobs.reason, 'expired');
  assert.equal(d.redkern.jobs.jobId, 'review:77');
});
