'use strict';

// JOB-Q-4: msg is stored as JSON. Buffers become base64, req/res, functions
// and cycles are dropped and reported, the encoded size is capped.

const BUFFER_TAG = '__redkernBuf';
const DROP_TOP = new Set(['req', 'res', '_msgid']);

function codecError(code, message, extra) {
  return Object.assign(new Error(message), { code }, extra || {});
}

/**
 * @param {object} msg
 * @returns {{ value: object, dropped: string[] }}
 */
function toPlain(msg) {
  const dropped = [];
  const stack = new Set();

  function walk(value, path) {
    if (value === null) return null;
    const type = typeof value;
    if (type === 'string' || type === 'boolean') return value;
    if (type === 'number') return Number.isFinite(value) ? value : null;
    if (type === 'bigint') return value.toString();
    if (type === 'function' || type === 'symbol' || type === 'undefined') {
      if (type !== 'undefined') dropped.push(path);
      return undefined;
    }
    if (Buffer.isBuffer(value)) return { [BUFFER_TAG]: value.toString('base64') };
    if (value instanceof Uint8Array) return { [BUFFER_TAG]: Buffer.from(value).toString('base64') };
    if (value instanceof Date) return Number.isNaN(value.getTime()) ? null : value.toISOString();
    if (stack.has(value)) {
      dropped.push(path);
      return undefined;
    }
    stack.add(value);
    try {
      if (typeof value.toJSON === 'function' && !Array.isArray(value)) {
        return walk(value.toJSON(), path);
      }
      if (Array.isArray(value)) {
        return value.map((item, index) => {
          const out = walk(item, `${path}[${index}]`);
          return out === undefined ? null : out;
        });
      }
      const out = {};
      for (const key of Object.keys(value)) {
        const child = walk(value[key], path ? `${path}.${key}` : key);
        if (child !== undefined) out[key] = child;
      }
      return out;
    } finally {
      stack.delete(value);
    }
  }

  const value = {};
  if (msg && typeof msg === 'object') stack.add(msg);
  for (const key of Object.keys(msg || {})) {
    if (DROP_TOP.has(key)) {
      if (key !== '_msgid') dropped.push(key);
      continue;
    }
    if (key === 'redkern' && msg.redkern && typeof msg.redkern === 'object') {
      const { jobs: _ignored, ...rest } = msg.redkern;
      const child = walk(rest, 'redkern');
      if (child && Object.keys(child).length) value.redkern = child;
      continue;
    }
    const child = walk(msg[key], key);
    if (child !== undefined) value[key] = child;
  }
  return { value, dropped };
}

function revive(value) {
  if (Array.isArray(value)) return value.map(revive);
  if (value && typeof value === 'object') {
    const keys = Object.keys(value);
    if (keys.length === 1 && keys[0] === BUFFER_TAG && typeof value[BUFFER_TAG] === 'string') {
      return Buffer.from(value[BUFFER_TAG], 'base64');
    }
    const out = {};
    for (const key of keys) out[key] = revive(value[key]);
    return out;
  }
  return value;
}

/** W3C trace context carried by the msg, if any (JOB-MET-3). */
function traceOf(msg) {
  const pick = (source) => {
    if (!source || typeof source !== 'object') return undefined;
    const traceparent = source.traceparent;
    if (typeof traceparent !== 'string' || !/^[\da-f]{2}-[\da-f]{32}-[\da-f]{16}-[\da-f]{2}$/i.test(traceparent)) return undefined;
    const out = { traceparent };
    if (typeof source.tracestate === 'string') out.tracestate = source.tracestate;
    return out;
  };
  return pick(msg) || pick(msg?.headers) || pick(msg?.otel) || undefined;
}

/**
 * @param {object} msg
 * @param {{ maxBytes: number, createdAt: number }} options
 * @returns {{ data: string, bytes: number, dropped: string[], trace?: object }}
 */
function encode(msg, { maxBytes, createdAt }) {
  const { value, dropped } = toPlain(msg);
  const trace = traceOf(msg);
  const envelope = { v: 1, createdAt, msg: value };
  if (trace) envelope.trace = trace;
  const data = JSON.stringify(envelope);
  const bytes = Buffer.byteLength(data, 'utf8');
  if (bytes > maxBytes) {
    throw codecError('JOB_TOO_LARGE', `Job msg is ${bytes} bytes, limit is ${maxBytes}`, { bytes, maxBytes });
  }
  return { data, bytes, dropped, trace };
}

/**
 * @param {string} data
 * @returns {{ msg: object, createdAt?: number, trace?: object }}
 */
function decode(data) {
  let envelope;
  try {
    envelope = JSON.parse(data);
  } catch {
    throw codecError('JOB_CORRUPT', 'Stored job is not valid JSON');
  }
  if (!envelope || envelope.v !== 1 || !envelope.msg || typeof envelope.msg !== 'object') {
    throw codecError('JOB_CORRUPT', 'Stored job has an unknown format');
  }
  return { msg: revive(envelope.msg), createdAt: envelope.createdAt, trace: envelope.trace };
}

module.exports = { encode, decode, traceOf, BUFFER_TAG };
