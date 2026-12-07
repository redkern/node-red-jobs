'use strict';

const PREFIX = 'review:';
const FIRST_ID = 100000000;

function checkOnce(results, count, excluded = new Set()) {
  const seen = new Set();
  let delivered = 0;
  let duplicates = 0;
  let unexpected = 0;
  let unique = 0;
  for (const result of results) {
    for (const id of result.ids) {
      delivered += 1;
      if (seen.has(id)) duplicates += 1;
      else {
        seen.add(id);
        const index = Number(id.slice(PREFIX.length)) - FIRST_ID;
        if (!id.startsWith(PREFIX) || !Number.isInteger(index) || index < 0 || index >= count ||
            id !== `${PREFIX}${FIRST_ID + index}` || excluded.has(id)) {
          unexpected += 1;
        } else {
          unique += 1;
        }
      }
    }
  }
  return { delivered, unique, duplicates, missing: count - excluded.size - unique, unexpected };
}

function assertDelivery(phase, result) {
  if (result.duplicates || result.missing || result.unexpected) {
    throw new Error(`${phase} delivery failed: ${result.missing} missing, ${result.duplicates} duplicates, ${result.unexpected} unexpected`);
  }
}

function assertPodsHealthy(pods) {
  for (const pod of pods) {
    if (pod.failure) throw new Error(`Worker ${pod.child.pid}: ${pod.failure}`);
    if (pod.warnings) throw new Error(`Worker ${pod.child.pid} reported ${pod.warnings} warning(s)`);
    if (pod.exited && (!pod.stopping || !pod.result || pod.exitCode !== 0)) {
      throw new Error(`Worker ${pod.child.pid} exited unexpectedly (code ${pod.exitCode}, signal ${pod.signal})`);
    }
  }
}

function steadyDuration(results, start, seconds) {
  const lastDelivery = Math.max(start, ...results.map((result) => result.lastDeliveryAt || start));
  return Math.max(seconds, (lastDelivery - start) / 1000);
}

module.exports = { checkOnce, assertDelivery, assertPodsHealthy, steadyDuration };
