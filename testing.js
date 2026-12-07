'use strict';

// JOB-NFR-3 (KIT-CRD-9): in-memory jobs store with a virtual clock for flow
// and unit tests. Same contract as the Redis store; see test/contract.js.

const { createVirtualClock } = require('@redkern/node-red-kit/testing');
const { createMemoryStore } = require('./lib/store-memory.js');

/**
 * @param {{ clock?: { now(): number }, start?: number }} [options]
 */
function createFakeJobs(options = {}) {
  const clock = options.clock || createVirtualClock(options.start === undefined ? Date.now() : options.start);
  return { clock, store: createMemoryStore({ clock }) };
}

module.exports = { createFakeJobs, createMemoryStore, createVirtualClock };
