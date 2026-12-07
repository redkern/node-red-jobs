'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const { spawnSync } = require('node:child_process');
const { checkOnce, assertDelivery, assertPodsHealthy, steadyDuration } = require('../../scripts/load-test-results.js');

test('load test rejects missing, duplicate and unexpected job IDs', () => {
  const valid = checkOnce([{ ids: ['review:100000000', 'review:100000001'] }], 2);
  assert.deepEqual(valid, { delivered: 2, unique: 2, duplicates: 0, missing: 0, unexpected: 0 });
  assert.doesNotThrow(() => assertDelivery('Drain', valid));

  const wrong = checkOnce([{ ids: ['review:100000000', 'review:100000002', 'review:100000000'] }], 2);
  assert.deepEqual(wrong, { delivered: 3, unique: 1, duplicates: 1, missing: 1, unexpected: 1 });
  assert.throws(() => assertDelivery('Drain', wrong), /1 missing, 1 duplicates, 1 unexpected/);
});

test('load test counts only jobs not acknowledged during latency measurement', () => {
  const excluded = new Set(['review:100000000']);
  const valid = checkOnce([{ ids: ['review:100000001'] }], 2, excluded);
  assert.equal(valid.missing, 0);
  assert.doesNotThrow(() => assertDelivery('Drain', valid));
  const repeated = checkOnce([{ ids: ['review:100000000', 'review:100000001'] }], 2, excluded);
  assert.equal(repeated.unexpected, 1);
  assert.throws(() => assertDelivery('Drain', repeated), /1 unexpected/);
});

test('load test rejects a steady window larger than the queue before connecting', () => {
  const result = spawnSync(process.execPath, [path.join(__dirname, '../../scripts/load-test.js')], {
    env: { ...process.env, TOTAL: '9', STEADY_RATE: '5', STEADY_SECONDS: '2' },
    encoding: 'utf8'
  });
  assert.notEqual(result.status, 0);
  assert.match(result.stderr, /TOTAL must be at least STEADY_RATE \* STEADY_SECONDS/);
});

test('load test rejects worker warnings and premature exits', () => {
  const pod = { child: { pid: 123 }, warnings: 0 };
  assert.doesNotThrow(() => assertPodsHealthy([pod]));
  assert.throws(() => assertPodsHealthy([{ ...pod, warnings: 1 }]), /reported 1 warning/);
  assert.throws(() => assertPodsHealthy([{ ...pod, exited: true, exitCode: 0 }]), /exited unexpectedly/);
  assert.throws(() => assertPodsHealthy([{ ...pod, failure: 'channel closed' }]), /channel closed/);
});

test('steady throughput includes delivery after the scheduled window', () => {
  assert.equal(steadyDuration([{ lastDeliveryAt: 11000 }], 1000, 10), 10);
  assert.equal(steadyDuration([{ lastDeliveryAt: 13000 }], 1000, 10), 12);
});
