'use strict';

const test = require('node:test');
const { createVirtualClock } = require('@redkern/node-red-kit/testing');
const { createMemoryStore } = require('../../lib/store-memory.js');
const { defineContract } = require('../contract.js');

defineContract(test, async () => {
  const clock = createVirtualClock(1_700_000_000_000);
  return { store: createMemoryStore({ clock }), advance: async (ms) => clock.advance(ms) };
});
