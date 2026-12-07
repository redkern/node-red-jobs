'use strict';

const { hashTag } = require('@redkern/node-red-kit/redis');

const QUEUE_NAME = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,99}$/;

/** JOB-Q-1: every key of a queue lives under `redkern:job:{<queue>}`. */
function keyBase(queue) {
  if (!validQueueName(queue)) throw Object.assign(new TypeError(`Invalid queue name: ${queue}`), { code: 'JOB_QUEUE_INVALID' });
  return hashTag('redkern:job', queue);
}

function validQueueName(queue) {
  return typeof queue === 'string' && QUEUE_NAME.test(queue);
}

module.exports = { keyBase, validQueueName, QUEUE_NAME };
