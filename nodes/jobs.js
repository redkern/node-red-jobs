'use strict';

const { randomUUID } = require('node:crypto');
const kit = require('@redkern/node-red-kit');
const Redis = require('ioredis');
const { createRedisClient, createCoord } = require('@redkern/node-red-kit/redis');
const { initializePalette } = require('../lib/palette.js');
const { createRedisStore } = require('../lib/store-redis.js');
const { keyBase, validQueueName } = require('../lib/keys.js');
const { encode } = require('../lib/codec.js');
const { createWorker } = require('../lib/worker.js');
const util = require('../lib/util.js');

const GAUGE_TICK_MS = 15000;
const START_QUEUE_TIMEOUT_MS = 30000;

/** Catch nodes only see `message`, so the code leads it. */
function coded(error) {
  if (error && error.code && typeof error.message === 'string' && !error.message.startsWith(`${error.code}:`)) {
    error.message = `${error.code}: ${error.message}`;
  }
  return error;
}

function parseRedisNodes(value) {
  let nodes;
  try {
    nodes = JSON.parse(value);
  } catch {
    nodes = null;
  }
  if (!Array.isArray(nodes) || !nodes.length || nodes.some((n) => !n || typeof n.host !== 'string' || !n.host.trim() || !Number.isInteger(n.port))) {
    throw new kit.ConfigError([{ field: 'redisNodes', code: 'INVALID', message: 'redisNodes must be a JSON array of { host, port }' }]);
  }
  return nodes.map(({ host, port }) => ({ host: host.trim(), port }));
}

function waitFor(promise, signal) {
  if (!signal) return promise;
  return new Promise((resolve, reject) => {
    if (signal.aborted) {
      reject(Object.assign(new Error('Node is closing'), { name: 'AbortError' }));
      return;
    }
    const onAbort = () => reject(Object.assign(new Error('Node is closing'), { name: 'AbortError' }));
    signal.addEventListener('abort', onAbort, { once: true });
    promise.then((value) => {
      signal.removeEventListener('abort', onAbort);
      resolve(value);
    }, (error) => {
      signal.removeEventListener('abort', onAbort);
      reject(error);
    });
  });
}

module.exports = function registerJobsNodes(RED) {
  const palette = initializePalette(RED);
  const { rk, metrics } = palette;

  function evaluate(value, type, node, msg) {
    return new Promise((resolve, reject) => {
      RED.util.evaluateNodeProperty(value, type, node, msg, (error, result) => (error ? reject(error) : resolve(result)));
    });
  }

  function queueOf(node, config) {
    const queueNode = RED.nodes.getNode(config.queue);
    if (!queueNode || !queueNode.jobsQueue) {
      throw new kit.ConfigError([{ field: 'queue', code: 'REQUIRED', message: 'A redkern-jobs-queue config node is required' }]);
    }
    return queueNode.jobsQueue;
  }

  function disabledInput(node, k) {
    // JOB-CTL-2: with REDKERN_JOBS_ENABLED=false schedule and cancel fail to catch.
    node.on('input', (msg, _send, done) => {
      const error = coded(Object.assign(new Error('Jobs palette is disabled on this instance'), { code: 'JOB_DISABLED' }));
      k.log.warn(error.message, { key: 'JOB_DISABLED' });
      done(error);
    });
  }

  async function resolveJobId(node, config, msg) {
    if (config.idType === 'uuid' || !config.idType) return randomUUID();
    if (config.idType === 'template') return util.checkId(util.renderTemplate(config.jobId, msg, RED.util.getMessageProperty, 'jobId'));
    const value = await evaluate(config.jobId, config.idType, node, msg);
    if (typeof value === 'number' && Number.isFinite(value)) return util.checkId(String(value));
    return util.checkId(value);
  }

  // ---------------------------------------------------------------- queue

  function QueueNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const k = rk.bind(this);
    const parsed = k.configure(config, {
      queueName: { type: 'str', required: true },
      redisMode: { type: 'enum', values: ['standalone', 'cluster'], default: 'standalone' },
      redisHost: { type: 'str', default: '' },
      redisPort: { type: 'int', default: 6379, min: 1, max: 65535 },
      redisNodes: { type: 'str', default: '' },
      redisDb: { type: 'int', default: 0, min: 0, max: 15 },
      redisTls: { type: 'bool', default: false },
      redisConnectTimeoutMs: { type: 'int', default: 10000, min: 100 },
      redisCommandTimeoutMs: { type: 'int', default: 5000, min: 100 },
      visibilityMs: { type: 'int', default: 300000, min: 1000 },
      ttlMs: { type: 'int', default: 21600000, min: 0 },
      maxAttempts: { type: 'int', default: 5, min: 1, max: 100 },
      retryInitialMs: { type: 'int', default: 30000, min: 0 },
      retryMaxMs: { type: 'int', default: 1800000, min: 0 },
      maxMsgBytes: { type: 'int', default: 65536, min: 256, max: 16777216 },
      lagWarnMs: { type: 'int', default: 60000, min: 0 }
    });

    let resolveReady;
    const ready = new Promise((resolve) => { resolveReady = resolve; });
    ready.catch(() => {});
    const runtime = {
      node,
      name: parsed.ok ? parsed.value.queueName : config.queueName,
      options: parsed.ok ? parsed.value : {},
      store: undefined,
      started: false,
      ready,
      completer: undefined
    };
    this.jobsQueue = runtime;

    if (parsed.ok && !validQueueName(parsed.value.queueName)) {
      k.log.error('Queue name must be 1-100 of A-Z a-z 0-9 . _ : -', { key: 'JOB_QUEUE_INVALID' });
    }
    if (parsed.ok && parsed.value.ttlMs > 0 && parsed.value.ttlMs < parsed.value.visibilityMs) {
      k.log.warn('ttl is shorter than visibility: a redelivered job will usually be expired', { key: 'JOB_TTL_SHORT' });
    }

    k.onStart(async (attempt) => {
      if (!parsed.ok) throw new kit.ConfigError(parsed.errors);
      const v = parsed.value;
      if (!validQueueName(v.queueName)) {
        throw new kit.ConfigError([{ field: 'queueName', code: 'INVALID', message: 'Queue name must be 1-100 of A-Z a-z 0-9 . _ : -' }]);
      }
      if (v.retryMaxMs < v.retryInitialMs) {
        throw new kit.ConfigError([{ field: 'retryMaxMs', code: 'INVALID', message: 'retryMaxMs must be >= retryInitialMs' }]);
      }
      if (v.redisMode === 'standalone' && !v.redisHost.trim()) {
        throw new kit.ConfigError([{ field: 'redisHost', code: 'REQUIRED', message: 'redisHost is required in standalone mode' }]);
      }
      const password = k.readSecret('redisPassword');
      const username = k.readSecret('redisUsername');
      const redis = createRedisClient({
        ioredis: Redis,
        domain: 'jobs',
        configId: node.id,
        role: 'shared',
        mode: v.redisMode,
        ...(v.redisMode === 'cluster' ? { nodes: parseRedisNodes(v.redisNodes) } : { host: v.redisHost.trim(), port: v.redisPort, db: v.redisDb }),
        ...(password ? { password } : {}),
        ...(username ? { username } : {}),
        ...(v.redisTls ? { tls: { rejectUnauthorized: true } } : {}),
        connectTimeout: v.redisConnectTimeoutMs,
        commandTimeout: v.redisCommandTimeoutMs,
        logger: { error: (error, meta) => k.log.error(error, meta) }
      });
      attempt.onClose(() => redis.close());
      await redis.connect();
      await checkEviction(redis.client, k);
      const store = createRedisStore(redis.client);
      const coord = createCoord(redis.client);
      runtime.store = store;
      runtime.options = v;
      runtime.name = v.queueName;
      runtime.completer = createWorker({
        store,
        queue: v.queueName,
        options: workerOptions(v, { pollMs: 1000, batchSize: 1, concurrency: 1, completion: 'ack' }),
        deliver: () => {},
        deadLetter: (job) => k.log.warn(`Job ${job.id} went dead with no local worker to emit it`, { key: 'JOB_DEAD_NO_WORKER' }),
        metrics,
        log: k.log
      });
      runtime.started = true;
      const unregister = palette.registerQueue(runtime);
      const releaseMetrics = k.metrics.acquire();
      const listener = k.internalServer.acquire(node.id, { node });
      k.track(listener.ready, { label: 'jobs internal listener' });
      const gauge = startGaugeSampler(runtime, coord, k);
      attempt.onClose(async () => {
        runtime.started = false;
        gauge();
        unregister();
        releaseMetrics();
        metrics.setQueueGauges(v.queueName, null);
        await listener.release();
      });
      resolveReady(runtime);
      k.status('ok', v.queueName);
    }, { startAlertMs: 60000 });
  }

  async function checkEviction(client, k) {
    // JOB-Q-2: job keys have no TTL; an allkeys-* policy can still evict them.
    try {
      const info = await (typeof client.nodes === 'function' ? client.nodes('master')[0] : client).info('memory');
      const policy = /maxmemory_policy:(\S+)/.exec(info)?.[1];
      if (policy && policy.startsWith('allkeys')) {
        k.log.warn(`Redis maxmemory-policy is ${policy}: jobs can be evicted. Use volatile-* or noeviction`, { key: 'JOB_EVICTION_POLICY' });
      }
    } catch {
      k.log.debug('Redis INFO memory is not available; eviction policy not checked', { key: 'JOB_INFO_UNAVAILABLE' });
    }
  }

  /** JOB-MET-1: one pod per tick reads queue gauges, through kit tickLock. */
  function startGaugeSampler(runtime, coord, k) {
    const token = `${kit.instanceId()}:${runtime.node.id}`;
    let stopped = false;
    let timer;
    const run = async () => {
      if (stopped) return;
      try {
        const scheduledAt = Math.floor(Date.now() / GAUGE_TICK_MS) * GAUGE_TICK_MS;
        const won = await coord.tickLock(`${keyBase(runtime.name)}:gauge`, { scheduledAt, ttlMs: GAUGE_TICK_MS * 2, token });
        if (won) metrics.setQueueGauges(runtime.name, await runtime.store.stats(runtime.name));
        else metrics.setQueueGauges(runtime.name, null);
      } catch (error) {
        k.log.warn(`Queue gauge sample failed: ${error.message}`, { key: 'JOB_GAUGE_FAILED' });
      }
      if (!stopped) timer = setTimeout(run, GAUGE_TICK_MS - (Date.now() % GAUGE_TICK_MS) + 50);
    };
    k.track(run(), { label: 'jobs gauge sample' });
    return () => {
      stopped = true;
      clearTimeout(timer);
    };
  }

  function workerOptions(queueOptions, worker) {
    return {
      pollMs: worker.pollMs,
      batchSize: worker.batchSize,
      concurrency: worker.concurrency,
      completion: worker.completion,
      visibilityMs: queueOptions.visibilityMs,
      maxAttempts: queueOptions.maxAttempts,
      retryInitialMs: queueOptions.retryInitialMs,
      retryMaxMs: queueOptions.retryMaxMs
    };
  }

  RED.nodes.registerType('redkern-jobs-queue', QueueNode, {
    credentials: { redisUsername: { type: 'text' }, redisPassword: { type: 'password' } }
  });

  // -------------------------------------------------------------- dependent

  function dependent(node, config, k, onInput, inputOptions) {
    let runtime;
    k.onStart(async (attempt) => {
      const queue = queueOf(node, config);
      runtime = await waitFor(queue.ready, attempt.signal);
    }, { startAlertMs: 60000 });
    k.onInput(async (msg, send) => {
      try {
        await onInput(msg, send, runtime);
      } catch (error) {
        throw coded(error);
      }
    }, { concurrency: 32, maxQueue: 1000, startQueueTimeoutMs: START_QUEUE_TIMEOUT_MS, ...inputOptions });
    return () => runtime;
  }

  // ------------------------------------------------------------- schedule

  function ScheduleNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const k = rk.bind(this);
    const parsed = k.configure({
      timeMode: config.timeMode,
      delay: config.delay === undefined || config.delay === null ? '0' : String(config.delay),
      delayType: config.delayType,
      delayUnit: config.delayUnit,
      at: config.at === undefined ? 'at' : String(config.at),
      atType: config.atType,
      jitterMs: config.jitterMs,
      idType: config.idType,
      onExists: config.onExists,
      ttl: config.ttl === undefined || config.ttl === null ? '' : String(config.ttl),
      ttlUnit: config.ttlUnit
    }, {
      timeMode: { type: 'enum', values: ['delay', 'at', 'nextOpenAt'], default: 'delay' },
      delay: { type: 'str', default: '0' },
      delayType: { type: 'enum', values: ['num', 'msg', 'flow', 'global', 'env'], default: 'num' },
      delayUnit: { type: 'enum', values: Object.keys(util.UNITS), default: 'min' },
      at: { type: 'str', default: 'at' },
      atType: { type: 'enum', values: ['msg', 'flow', 'global', 'env'], default: 'msg' },
      jitterMs: { type: 'int', default: 0, min: 0, max: 86400000 },
      idType: { type: 'enum', values: ['uuid', 'msg', 'template', 'str'], default: 'uuid' },
      onExists: { type: 'enum', values: ['replace', 'keep', 'error'], default: 'replace' },
      ttl: { type: 'str', default: '' },
      ttlUnit: { type: 'enum', values: Object.keys(util.UNITS), default: 'h' }
    });
    const tags = Array.isArray(config.tags) ? config.tags.filter((t) => typeof t === 'string' && t.trim()) : [];
    if (tags.length > util.MAX_TAGS) k.log.error(`At most ${util.MAX_TAGS} tags per node`, { key: 'JOB_TAGS_LIMIT' });
    const rate = util.createRate(3600000, 60000);
    let warnedDropped = false;

    if (!rk.enabled) {
      disabledInput(node, k);
      return;
    }

    dependent(node, config, k, async (msg, send, runtime) => {
      if (!parsed.ok) throw new kit.ConfigError(parsed.errors);
      if (tags.length > util.MAX_TAGS) throw util.jobError('JOB_TAGS_LIMIT', `At most ${util.MAX_TAGS} tags per node`);
      const v = parsed.value;
      const jobId = await resolveJobId(node, { idType: v.idType, jobId: config.jobId }, msg);
      const jobTags = tags.map((t) => util.checkTag(util.renderTemplate(t.trim(), msg, RED.util.getMessageProperty, 'tag')));
      const jitter = v.jitterMs > 0 ? Math.floor(Math.random() * (v.jitterMs + 1)) : 0;
      const timing = {};
      if (v.timeMode === 'delay') {
        const raw = await evaluate(v.delay, v.delayType, node, msg);
        timing.delayMs = util.toMs(raw, v.delayUnit) + jitter;
      } else if (v.timeMode === 'at') {
        const raw = await evaluate(v.at, v.atType, node, msg);
        timing.atMs = util.toEpochMs(raw, 'at') + jitter;
      } else {
        // JOB-INT-1: next window from the scheduler time gate
        const raw = msg?.redkern?.scheduler?.nextOpenAt;
        if (raw === undefined || raw === null) timing.delayMs = jitter;
        else timing.atMs = util.toEpochMs(raw, 'msg.redkern.scheduler.nextOpenAt') + jitter;
      }
      const ttlMs = v.ttl === '' ? runtime.options.ttlMs : util.toMs(v.ttl, v.ttlUnit);
      const encoded = encode(msg, { maxBytes: runtime.options.maxMsgBytes, createdAt: Date.now() });
      if (encoded.dropped.length && !warnedDropped) {
        warnedDropped = true;
        k.log.warn(`Not stored with the job: ${encoded.dropped.slice(0, 5).join(', ')}`, { key: 'JOB_FIELDS_DROPPED' });
      }
      const result = await runtime.store.schedule(runtime.name, {
        id: jobId, ...timing, ttlMs, data: encoded.data, tags: jobTags, onExists: v.onExists
      });
      if (result.result === 'exists') throw util.jobError('JOB_EXISTS', `Job ${jobId} already exists in queue ${runtime.name}`);
      metrics.inc('redkern_jobs_scheduled_total', { queue: runtime.name, result: result.result });
      rate.add();
      k.status('ok', `scheduled ${util.formatCount(rate.total())}/h`);
      msg.redkern = { ...(msg.redkern && typeof msg.redkern === 'object' ? msg.redkern : {}) };
      msg.redkern.jobs = {
        queue: runtime.name,
        jobId,
        result: result.result,
        tags: jobTags,
        ...(result.result === 'kept' ? {} : { dueAt: result.dueAt, scheduledAt: result.now, expiresAt: result.expiresAt || null })
      };
      send(msg);
    });
  }
  RED.nodes.registerType('redkern-jobs-schedule', ScheduleNode);

  // --------------------------------------------------------------- cancel

  function CancelNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const k = rk.bind(this);
    const parsed = k.configure({ by: config.by, idType: config.idType }, {
      by: { type: 'enum', values: ['id', 'tag'], default: 'id' },
      idType: { type: 'enum', values: ['msg', 'template', 'str'], default: 'msg' }
    });
    if (!rk.enabled) {
      disabledInput(node, k);
      return;
    }
    dependent(node, config, k, async (msg, send, runtime) => {
      if (!parsed.ok) throw new kit.ConfigError(parsed.errors);
      const v = parsed.value;
      let cancelled;
      const info = { queue: runtime.name };
      if (v.by === 'id') {
        const jobId = await resolveJobId(node, { idType: v.idType, jobId: config.jobId }, msg);
        cancelled = await runtime.store.cancel(runtime.name, jobId);
        info.jobId = jobId;
      } else {
        const tag = util.checkTag(util.renderTemplate(String(config.tag || ''), msg, RED.util.getMessageProperty, 'tag'));
        cancelled = await palette.cancelAllByTag(runtime, tag, k.signal);
        info.tag = tag;
      }
      metrics.inc('redkern_jobs_cancelled_total', { queue: runtime.name }, cancelled);
      k.status(cancelled ? 'ok' : 'idle', `cancelled ${cancelled}`);
      msg.redkern = { ...(msg.redkern && typeof msg.redkern === 'object' ? msg.redkern : {}) };
      msg.redkern.jobs = { ...info, cancelled };
      send(msg);
    });
  }
  RED.nodes.registerType('redkern-jobs-cancel', CancelNode);

  // --------------------------------------------------------------- worker

  function WorkerNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const k = rk.bind(this);
    const parsed = k.configure({
      pollMs: config.pollMs, batchSize: config.batchSize, concurrency: config.concurrency, completion: config.completion
    }, {
      pollMs: { type: 'int', default: 1000, min: 50, max: 60000 },
      batchSize: { type: 'int', default: 10, min: 1, max: 1000 },
      concurrency: { type: 'int', default: 10, min: 1, max: 10000 },
      completion: { type: 'enum', values: ['ack', 'auto'], default: 'ack' }
    });
    const dueRate = util.createRate(10000, 1000);
    let state = { inflight: 0, concurrency: parsed.ok ? parsed.value.concurrency : 0, paused: false, lagMs: 0 };
    let statsCache = { at: 0, ready: 0 };

    function render(runtime) {
      if (!runtime) return;
      const warnLag = runtime.options.lagWarnMs > 0 && state.lagMs > runtime.options.lagWarnMs;
      // JOB-UI-3 (kit caps status text at 19 characters)
      if (state.paused) {
        k.status('paused', `paused · ${util.formatCount(statsCache.ready)} due`);
      } else if (state.failing) {
        k.status('error', 'redis unavailable');
      } else if (state.inflight >= state.concurrency) {
        k.status(warnLag ? 'warn' : 'ok', `lag ${util.formatShort(state.lagMs)} · conc ${state.inflight}/${state.concurrency}`);
      } else {
        const perSec = dueRate.total() / 10;
        k.status(warnLag ? 'warn' : 'ok', `due ${util.formatCount(perSec)}/s · lag ${util.formatShort(state.lagMs)}`);
      }
    }

    if (!rk.enabled) return;

    k.onStart(async (attempt) => {
      if (!parsed.ok) throw new kit.ConfigError(parsed.errors);
      const queue = queueOf(node, config);
      const runtime = await waitFor(queue.ready, attempt.signal);
      const v = parsed.value;
      const entry = { node, engine: undefined };
      const engine = createWorker({
        store: runtime.store,
        queue: runtime.name,
        options: workerOptions(runtime.options, v),
        metrics,
        log: k.log,
        deliver: (job, decoded) => {
          const msg = decoded.msg;
          msg._msgid = RED.util.generateId();
          const redkern = msg.redkern && typeof msg.redkern === 'object' ? msg.redkern : {};
          msg.redkern = {
            ...redkern,
            jobs: {
              queue: runtime.name,
              jobId: job.id,
              token: job.token,
              dueAt: job.dueAt,
              scheduledAt: job.createdAt || decoded.createdAt || null,
              attempt: job.attempts,
              tags: job.tags,
              ...(decoded.trace ? { trace: decoded.trace } : {})
            }
          };
          dueRate.add();
          node.send([msg, null]);
        },
        deadLetter: (job, msg, reason) => {
          const out = msg && typeof msg === 'object' ? msg : { payload: null };
          out._msgid = RED.util.generateId();
          const redkern = out.redkern && typeof out.redkern === 'object' ? out.redkern : {};
          out.redkern = {
            ...redkern,
            jobs: {
              ...(redkern.jobs || {}),
              queue: runtime.name,
              jobId: job.id,
              dueAt: job.dueAt,
              attempt: job.attempts,
              tags: job.tags,
              reason
            }
          };
          node.send([null, out]);
        },
        onState: (next) => {
          state = next;
          if (state.paused || state.inflight >= state.concurrency) {
            if (Date.now() - statsCache.at > 5000) {
              statsCache.at = Date.now();
              runtime.store.stats(runtime.name).then((stats) => {
                statsCache = { at: Date.now(), ready: stats.ready };
                if (stats.oldestDueAt !== null && stats.oldestDueAt <= stats.now) state.lagMs = stats.now - stats.oldestDueAt;
                render(runtime);
              }, () => {});
            }
          }
          render(runtime);
        }
      });
      entry.engine = engine;
      const unregister = palette.registerWorker(runtime.name, entry);
      engine.start();
      render(runtime);
      attempt.onClose(() => {
        engine.stop();
        unregister();
      });
    }, { startAlertMs: 60000 });
  }
  RED.nodes.registerType('redkern-jobs-worker', WorkerNode);

  // ------------------------------------------------------------------ ack

  function AckNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const k = rk.bind(this);
    const parsed = k.configure({ action: config.action }, {
      action: { type: 'enum', values: ['ack', 'nack', 'msg'], default: 'ack' }
    });
    const counts = { ack: 0, nack: 0 };
    if (!rk.enabled) {
      disabledInput(node, k);
      return;
    }
    dependent(node, config, k, async (msg, _send, runtime) => {
      if (!parsed.ok) throw new kit.ConfigError(parsed.errors);
      const info = msg?.redkern?.jobs;
      if (!info || typeof info.jobId !== 'string' || typeof info.token !== 'string' || !Number.isInteger(info.attempt)) {
        throw util.jobError('JOB_NOT_A_JOB', 'msg.redkern.jobs from a jobs worker is required');
      }
      if (info.queue !== runtime.name) {
        throw util.jobError('JOB_QUEUE_MISMATCH', `msg is from queue ${info.queue}, this node acks ${runtime.name}`);
      }
      let action = parsed.value.action;
      if (action === 'msg') action = info.action === 'nack' || msg.action === 'nack' ? 'nack' : 'ack';
      const job = { id: info.jobId, token: info.token, attempts: info.attempt, dueAt: info.dueAt, tags: info.tags || [] };
      const retryAfterMs = Number.isFinite(msg.retryAfterMs) ? msg.retryAfterMs : Number.isFinite(info.retryAfterMs) ? info.retryAfterMs : undefined;
      const owner = palette.findWorker(runtime.name, job.id, job.token);
      const engine = owner?.engine || runtime.completer;
      const outcome = await engine.complete(job, action, { retryAfterMs, msg });
      if (outcome.result === 'conflict') {
        k.log.warn(`Job ${job.id}: token does not match (redelivered or cancelled and gone)`, { key: 'JOB_TOKEN_CONFLICT' });
        k.status('warn', 'token conflict');
        return;
      }
      counts[action] += 1;
      k.status('ok', `ack ${util.formatCount(counts.ack)} · nack ${util.formatCount(counts.nack)}`);
    });
  }
  RED.nodes.registerType('redkern-jobs-ack', AckNode);

  // -------------------------------------------------------------- inspect

  function InspectNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const k = rk.bind(this);
    if (!rk.enabled) {
      disabledInput(node, k);
      return;
    }
    dependent(node, config, k, async (msg, send, runtime) => {
      const control = msg.control;
      if (control === 'pause' || control === 'resume') {
        await runtime.store.setPaused(runtime.name, control === 'pause');
        palette.audit(control.toUpperCase(), runtime.name, `node=${node.id}`);
        msg.payload = { queue: runtime.name, paused: control === 'pause' };
      } else if (control !== undefined) {
        throw util.jobError('JOB_CONTROL_INVALID', 'msg.control must be pause or resume');
      } else if (msg.jobId !== undefined) {
        const job = await runtime.store.get(runtime.name, util.checkId(String(msg.jobId)));
        if (job) {
          const { data: _data, ...rest } = job;
          msg.payload = { queue: runtime.name, job: rest };
        } else {
          msg.payload = { queue: runtime.name, job: null };
        }
      } else if (msg.tag !== undefined) {
        const { total, ids } = await runtime.store.byTag(runtime.name, util.checkTag(String(msg.tag)), 100);
        msg.payload = { queue: runtime.name, tag: msg.tag, total, ids };
      } else {
        const [stats, histogram] = await Promise.all([
          runtime.store.stats(runtime.name),
          runtime.store.histogram(runtime.name, 3600000, 12)
        ]);
        const lagMs = stats.oldestDueAt !== null && stats.oldestDueAt <= stats.now ? stats.now - stats.oldestDueAt : 0;
        msg.payload = { queue: runtime.name, ...stats, lagMs, histogram: histogram.counts };
        k.status(stats.paused ? 'paused' : 'ok', stats.paused ? `paused · ${stats.ready} due` : `lag ${util.formatShort(lagMs)}`);
      }
      send(msg);
    });
  }
  RED.nodes.registerType('redkern-jobs-inspect', InspectNode);
};
