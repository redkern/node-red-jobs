'use strict';

const test = require('node:test');
const Redis = require('ioredis');
const { createRedisStore } = require('../../lib/store-redis.js');
const { defineContract } = require('../contract.js');

if (!process.env.JOBS_REDIS_CLUSTER_NODES) {
  test('Redis Cluster store contract', { skip: 'Set JOBS_REDIS_CLUSTER_NODES to reachable Redis Cluster nodes' }, () => {});
} else {
  const nodes = JSON.parse(process.env.JOBS_REDIS_CLUSTER_NODES);
  defineContract(test, async () => {
    const client = new Redis.Cluster(nodes);
    return {
      store: createRedisStore(client),
      advance: (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
      close: () => client.quit()
    };
  });
}
