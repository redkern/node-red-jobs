'use strict';

const kit = require('@redkern/node-red-kit');
const { createMetrics, CONTENT_TYPE } = require('./metrics.js');
const { checkId, checkTag, toEpochMs, jobError } = require('./util.js');
const { decode } = require('./codec.js');

const DOMAIN = 'jobs';
const INTERNAL_PORT = 9557;
const SETTINGS_TYPE = 'redkern-jobs-queue';
const palettes = new WeakMap();

function hasMetricsToken(RED) {
  const fromEnv = kit.readEnv('REDKERN_JOBS_METRICS_TOKEN');
  if (typeof fromEnv === 'string' && fromEnv.trim() !== '') return true;
  const fromSettings = RED.settings?.redkernJobsQueueMetricsToken;
  return typeof fromSettings === 'string' && fromSettings.trim() !== '';
}

/**
 * One palette context per Node-RED runtime: kit init, metrics, queue and
 * worker registries, admin routes (JOB-CTL-1).
 */
function initializePalette(RED) {
  let palette = palettes.get(RED);
  if (palette) return palette;

  const metrics = createMetrics();
  const metricsToken = hasMetricsToken(RED);
  // JOB-MET-1: /metrics on the internal listener (9557). Loopback-only by
  // default; with REDKERN_JOBS_METRICS_TOKEN it listens on 0.0.0.0 with a token.
  const rk = kit.init(RED, {
    domain: DOMAIN,
    settingsType: SETTINGS_TYPE,
    ...(metricsToken ? { secrets: { metrics: { required: true } } } : {}),
    metrics: { contentType: CONTENT_TYPE, metrics: () => metrics.render() },
    internalServer: {
      port: INTERNAL_PORT,
      routes: [{
        method: 'GET',
        path: '/metrics',
        auth: metricsToken ? { token: 'metrics' } : 'local',
        handler: async (_request, response) => response.text(metrics.render(), CONTENT_TYPE)
      }]
    }
  });

  const queues = new Map(); // name -> Set<queue runtime>
  const workers = new Map(); // name -> Set<{ node, engine }>
  const admin = rk.plugin({ id: 'jobs-admin' });

  function addTo(map, name, value) {
    let set = map.get(name);
    if (!set) {
      set = new Set();
      map.set(name, set);
    }
    set.add(value);
    return () => {
      set.delete(value);
      if (!set.size) map.delete(name);
    };
  }

  function queueRuntime(name) {
    const set = queues.get(name);
    if (!set) return undefined;
    for (const runtime of set) if (runtime.started) return runtime;
    return undefined;
  }

  function findWorker(name, id, token) {
    const set = workers.get(name);
    if (!set) return undefined;
    for (const entry of set) if (entry.engine?.holds(id, token)) return entry;
    for (const entry of set) if (entry.engine) return entry;
    return undefined;
  }

  // JOB-CTL-1: admin routes on httpAdmin through the kit route registry.
  const routeRegistries = [];
  const route = (method, path, permission, handler) => {
    const guarded = async (request, response, active) => {
      try {
        await handler(request, response, active);
      } catch (error) {
        if (!(error instanceof kit.PublicError) && typeof error?.code === 'string' && error.code.startsWith('JOB_')) {
          throw new kit.PublicError(400, error.message, { code: error.code });
        }
        throw error;
      }
    };
    routeRegistries.push(rk.createRouteRegistry({ method, path, permission, handler: guarded }));
  };

  function runtimeFrom(active, name) {
    if (typeof name !== 'string' || !name) throw new kit.PublicError(400, 'queue is required', { code: 'JOB_QUEUE_REQUIRED' });
    for (const runtime of active.values()) if (runtime.name === name && runtime.started) return runtime;
    throw new kit.PublicError(404, `Queue ${name} is not active on this instance`, { code: 'JOB_QUEUE_UNKNOWN' });
  }

  function audit(action, queue, detail) {
    admin.log.info(`audit action=${action} queue=${queue}${detail ? ` ${detail}` : ''}`, { key: `AUDIT_${action}` });
  }

  function publicJob(job) {
    if (!job) return null;
    const { data: _data, ...rest } = job;
    return rest;
  }

  route('GET', '/queues', rk.names.permRead, async (_request, response, active) => {
    const seen = new Map();
    for (const runtime of active.values()) if (runtime.started && !seen.has(runtime.name)) seen.set(runtime.name, runtime);
    const out = [];
    for (const runtime of seen.values()) {
      try {
        const [stats, histogram] = await Promise.all([
          runtime.store.stats(runtime.name),
          runtime.store.histogram(runtime.name, 3600000, 12)
        ]);
        const lagMs = stats.oldestDueAt !== null && stats.oldestDueAt <= stats.now ? stats.now - stats.oldestDueAt : 0;
        out.push({
          name: runtime.name,
          ...stats,
          lagMs,
          lagWarnMs: runtime.options.lagWarnMs,
          histogram: histogram.counts,
          localWorkers: workers.get(runtime.name)?.size || 0
        });
      } catch (error) {
        out.push({ name: runtime.name, error: error.message });
      }
    }
    out.sort((a, b) => a.name.localeCompare(b.name));
    response.json({ queues: out });
  });

  route('GET', '/job', rk.names.permRead, async (request, response, active) => {
    const runtime = runtimeFrom(active, request.query.queue);
    if (request.query.id) {
      const job = await runtime.store.get(runtime.name, checkId(String(request.query.id)));
      if (!job) throw new kit.PublicError(404, 'Job not found', { code: 'JOB_NOT_FOUND' });
      response.json({ job: publicJob(job) });
      return;
    }
    if (request.query.tag) {
      const { total, ids } = await runtime.store.byTag(runtime.name, checkTag(String(request.query.tag)), 50);
      const jobs = [];
      for (const id of ids) {
        const job = await runtime.store.get(runtime.name, id);
        if (job) jobs.push(publicJob(job));
      }
      response.json({ total, jobs });
      return;
    }
    throw new kit.PublicError(400, 'id or tag is required', { code: 'JOB_QUERY_REQUIRED' });
  });

  // Reading the stored msg needs the data permission: it may hold personal data.
  route('GET', '/job-data', rk.names.permData, async (request, response, active) => {
    const runtime = runtimeFrom(active, request.query.queue);
    const job = await runtime.store.get(runtime.name, checkId(String(request.query.id || '')));
    if (!job) throw new kit.PublicError(404, 'Job not found', { code: 'JOB_NOT_FOUND' });
    let msg = null;
    try {
      msg = decode(job.data).msg;
    } catch {
      msg = null;
    }
    audit('READ_DATA', runtime.name, `id=${job.id}`);
    response.json({ id: job.id, msg });
  });

  const write = (path, action, fn) => route('POST', path, rk.names.permWrite, async (request, response, active) => {
    const body = request.body || {};
    const runtime = runtimeFrom(active, body.queue);
    const result = await fn(runtime, body);
    audit(action, runtime.name, result.detail);
    response.json(result.body);
  });

  write('/run-now', 'RUN_NOW', async (runtime, body) => {
    const id = checkId(String(body.id || ''));
    const dueAt = await runtime.store.runNow(runtime.name, id);
    if (dueAt === null) throw new kit.PublicError(409, 'Job is not waiting in the queue', { code: 'JOB_NOT_SCHEDULED' });
    return { body: { id, dueAt }, detail: `id=${id}` };
  });
  write('/reschedule', 'RESCHEDULE', async (runtime, body) => {
    const id = checkId(String(body.id || ''));
    let at;
    try {
      at = toEpochMs(body.at);
    } catch (error) {
      throw new kit.PublicError(400, error.message, { code: 'JOB_TIME_INVALID' });
    }
    const dueAt = await runtime.store.reschedule(runtime.name, id, at);
    if (dueAt === null) throw new kit.PublicError(409, 'Job is not waiting in the queue', { code: 'JOB_NOT_SCHEDULED' });
    return { body: { id, dueAt }, detail: `id=${id} dueAt=${new Date(dueAt).toISOString()}` };
  });
  write('/cancel', 'CANCEL', async (runtime, body) => {
    if (body.id) {
      const id = checkId(String(body.id));
      const cancelled = await runtime.store.cancel(runtime.name, id);
      metrics.inc('redkern_jobs_cancelled_total', { queue: runtime.name }, cancelled);
      return { body: { cancelled }, detail: `id=${id}` };
    }
    if (body.tag) {
      const tag = checkTag(String(body.tag));
      const cancelled = await cancelAllByTag(runtime, tag);
      metrics.inc('redkern_jobs_cancelled_total', { queue: runtime.name }, cancelled);
      return { body: { cancelled }, detail: `tag=${tag} cancelled=${cancelled}` };
    }
    throw new kit.PublicError(400, 'id or tag is required', { code: 'JOB_QUERY_REQUIRED' });
  });
  write('/pause', 'PAUSE', async (runtime) => {
    await runtime.store.setPaused(runtime.name, true);
    return { body: { paused: true } };
  });
  write('/resume', 'RESUME', async (runtime) => {
    await runtime.store.setPaused(runtime.name, false);
    return { body: { paused: false } };
  });

  /** JOB-SCH-5: tag cancel in batches of 500 so Redis is never blocked long. */
  async function cancelAllByTag(runtime, tag, signal) {
    let total = 0;
    for (;;) {
      if (signal?.aborted) throw jobError('NODE_CLOSING', 'Node is closing');
      const { removed, more } = await runtime.store.cancelTag(runtime.name, tag, 500);
      total += removed;
      if (!more) return total;
    }
  }

  palette = {
    RED,
    rk,
    metrics,
    queues,
    workers,
    queueRuntime,
    findWorker,
    cancelAllByTag,
    audit,
    registerQueue(runtime) {
      const removeQueue = addTo(queues, runtime.name, runtime);
      for (const registry of routeRegistries) registry.add(runtime.node.id, runtime);
      return () => {
        removeQueue();
        for (const registry of routeRegistries) registry.remove(runtime.node.id);
      };
    },
    registerWorker(name, entry) {
      return addTo(workers, name, entry);
    }
  };
  palettes.set(RED, palette);
  return palette;
}

module.exports = { initializePalette, DOMAIN, INTERNAL_PORT };
