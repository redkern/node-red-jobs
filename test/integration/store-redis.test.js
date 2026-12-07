'use strict';

const test = require('node:test');
const Redis = require('ioredis');
const { createRedisStore } = require('../../lib/store-redis.js');
const { defineContract } = require('../contract.js');

const url = process.env.REDIS_URL || 'redis://127.0.0.1:6379/15';

defineContract(test, async () => {
  const client = new Redis(url, { lazyConnect: true, maxRetriesPerRequest: 1 });
  await client.connect();
  return {
    store: createRedisStore(client),
    advance: (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
    close: () => client.quit()
  };
});
