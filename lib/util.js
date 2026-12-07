'use strict';

const kit = require('@redkern/node-red-kit');

const UNITS = Object.freeze({ ms: 1, s: 1000, min: 60000, h: 3600000, d: 86400000 });
const TEMPLATE = /\{\{\s*([^{}\s]+)\s*\}\}/g;
const MAX_ID_BYTES = 200;
const MAX_TAG_BYTES = 200;
const MAX_TAGS = 8;

function jobError(code, message, extra) {
  return Object.assign(new Error(message), { code }, extra || {});
}

/**
 * `review:{{payload.tripId}}` → `review:42`. A missing or non-scalar value is an error.
 * @param {string} template
 * @param {object} msg
 * @param {(msg: object, path: string) => unknown} getProperty
 */
function renderTemplate(template, msg, getProperty, field = 'template') {
  return String(template).replace(TEMPLATE, (_match, path) => {
    let value;
    try {
      value = getProperty(msg, path);
    } catch {
      value = undefined;
    }
    if (value === undefined || value === null || value === '' || (typeof value === 'object')) {
      throw jobError('JOB_TEMPLATE_MISSING', `${field}: msg.${path} is missing or not a scalar`);
    }
    return String(value);
  });
}

function checkId(id, field = 'jobId') {
  if (typeof id !== 'string' || id.length === 0) throw jobError('JOB_ID_INVALID', `${field} must be a non-empty string`);
  if (Buffer.byteLength(id, 'utf8') > MAX_ID_BYTES) throw jobError('JOB_ID_INVALID', `${field} is longer than ${MAX_ID_BYTES} bytes`);
  if (/[\u0000-\u001f]/.test(id)) throw jobError('JOB_ID_INVALID', `${field} contains control characters`);
  return id;
}

function checkTag(tag) {
  if (typeof tag !== 'string' || tag.length === 0) throw jobError('JOB_TAG_INVALID', 'tag must be a non-empty string');
  if (Buffer.byteLength(tag, 'utf8') > MAX_TAG_BYTES) throw jobError('JOB_TAG_INVALID', `tag is longer than ${MAX_TAG_BYTES} bytes`);
  if (/[\u0000-\u001f{}]/.test(tag)) throw jobError('JOB_TAG_INVALID', 'tag contains braces or control characters');
  return tag;
}

function toMs(value, unit) {
  const factor = UNITS[unit];
  if (!factor) throw jobError('JOB_TIME_INVALID', `Unknown delay unit: ${unit}`);
  const number = typeof value === 'string' && value.trim() !== '' ? Number(value) : value;
  if (typeof number !== 'number' || !Number.isFinite(number) || number < 0) {
    throw jobError('JOB_TIME_INVALID', 'delay must be a non-negative number');
  }
  return Math.round(number * factor);
}

/** ISO 8601 string, epoch ms number or numeric string, or Date. */
function toEpochMs(value, field = 'at') {
  if (value instanceof Date) value = value.getTime();
  if (typeof value === 'string' && /^\d+$/.test(value.trim())) value = Number(value.trim());
  if (typeof value === 'number') {
    if (!Number.isFinite(value) || value < 0) throw jobError('JOB_TIME_INVALID', `${field} must be epoch ms`);
    return Math.round(value);
  }
  if (typeof value === 'string' && /^\d{4}-\d{2}-\d{2}T/.test(value)) {
    const ms = Date.parse(value);
    if (Number.isFinite(ms)) return ms;
  }
  throw jobError('JOB_TIME_INVALID', `${field} must be ISO 8601 or epoch ms`);
}

/**
 * JOB-WRK-4: full-jitter exponential delay for attempt N through kit backoff.
 */
function retryDelayMs(attempt, { initialMs, maxMs }) {
  const delay = kit.backoff({ initial: initialMs, max: maxMs, jitter: 'full' });
  let value = 0;
  for (let i = 0; i < Math.max(1, attempt); i += 1) value = delay.next();
  return Math.round(value);
}

function formatDuration(ms) {
  if (!Number.isFinite(ms) || ms < 0) return '?';
  if (ms < 1000) return `${Math.round(ms)} ms`;
  if (ms < 60000) return `${trim(ms / 1000)} s`;
  if (ms < 3600000) return `${trim(ms / 60000)} min`;
  if (ms < 86400000) return `${trim(ms / 3600000)} h`;
  return `${trim(ms / 86400000)} d`;
}

function formatShort(ms) {
  if (ms < 1000) return `${Math.round(ms)}ms`;
  if (ms < 60000) return `${trim(ms / 1000)}s`;
  if (ms < 3600000) return `${Math.round(ms / 60000)}m`;
  return `${trim(ms / 3600000)}h`;
}

function formatCount(n) {
  if (n < 1000) return String(Math.round(n * 10) / 10);
  if (n < 1e6) return `${trim(n / 1000)}k`;
  return `${trim(n / 1e6)}M`;
}

function trim(n) {
  return String(Math.round(n * 10) / 10);
}

/** Sliding-window event rate, one bucket per `bucketMs`. */
function createRate(windowMs, bucketMs, now = Date.now) {
  const buckets = new Map();
  return {
    add(count = 1) {
      const key = Math.floor(now() / bucketMs);
      buckets.set(key, (buckets.get(key) || 0) + count);
      if (buckets.size > windowMs / bucketMs + 2) {
        const min = key - windowMs / bucketMs;
        for (const k of buckets.keys()) if (k <= min) buckets.delete(k);
      }
    },
    total() {
      const min = Math.floor(now() / bucketMs) - windowMs / bucketMs;
      let sum = 0;
      for (const [k, v] of buckets) if (k > min) sum += v;
      return sum;
    }
  };
}

module.exports = {
  UNITS,
  MAX_TAGS,
  jobError,
  renderTemplate,
  checkId,
  checkTag,
  toMs,
  toEpochMs,
  retryDelayMs,
  formatDuration,
  formatShort,
  formatCount,
  createRate
};
