'use strict';

// JOB-NFR-3: in-memory store with the same contract as the Redis store,
// driven by a virtual clock. The contract suite runs against both.

const { validQueueName } = require('./keys.js');

const HOUR = 3600000;

/**
 * @param {{ clock: { now(): number } }} options
 */
function createMemoryStore({ clock }) {
  if (!clock || typeof clock.now !== 'function') throw new TypeError('clock with now() is required');
  const queues = new Map();
  let seq = 0;

  function q(name) {
    if (!validQueueName(name)) throw Object.assign(new TypeError(`Invalid queue name: ${name}`), { code: 'JOB_QUEUE_INVALID' });
    let state = queues.get(name);
    if (!state) {
      state = { due: new Map(), proc: new Map(), data: new Map(), meta: new Map(), tags: new Map(), next: new Map(), paused: false, dead: new Map() };
      queues.set(name, state);
    }
    return state;
  }

  const now = () => Math.floor(clock.now());

  function tagSet(s, tag) {
    let set = s.tags.get(tag);
    if (!set) {
      set = new Set();
      s.tags.set(tag, set);
    }
    return set;
  }
  function untag(s, id, tags) {
    for (const tag of tags || []) {
      const set = s.tags.get(tag);
      if (set) {
        set.delete(id);
        if (!set.size) s.tags.delete(tag);
      }
    }
  }
  function retag(s, id, tags) {
    for (const tag of tags || []) tagSet(s, tag).add(id);
  }
  function put(s, item, t) {
    const m = { tags: item.tags.slice(), attempts: 0, createdAt: item.createdAt || t };
    if (item.expiresAt > 0) m.expiresAt = item.expiresAt;
    s.meta.set(item.id, m);
    s.data.set(item.id, item.data);
    s.due.set(item.id, item.dueAt);
    retag(s, item.id, item.tags);
  }
  function drop(s, id, m) {
    untag(s, id, m?.tags);
    s.due.delete(id);
    s.proc.delete(id);
    s.data.delete(id);
    s.meta.delete(id);
  }
  function dropNext(s, id) {
    const item = s.next.get(id);
    if (!item) return 0;
    const m = s.meta.get(id);
    const keep = new Set(m && !m.cancelled ? m.tags : []);
    for (const tag of item.tags) if (!keep.has(tag)) untag(s, id, [tag]);
    s.next.delete(id);
    return 1;
  }
  function finish(s, id, m, t) {
    drop(s, id, m);
    const item = s.next.get(id);
    if (item) {
      s.next.delete(id);
      put(s, item, t);
    }
  }
  function sortedDue(s) {
    return [...s.due.entries()].sort((a, b) => a[1] - b[1] || (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
  }

  return Object.freeze({
    kind: 'memory',

    async schedule(queue, { id, delayMs, atMs, ttlMs, data, tags, onExists }) {
      const s = q(queue);
      const t = now();
      let dueAt = atMs !== undefined ? atMs : t + delayMs;
      if (dueAt < t) dueAt = t;
      const item = { id, data, tags: tags.slice(), dueAt, expiresAt: ttlMs > 0 ? dueAt + ttlMs : 0, createdAt: t };
      const m = s.meta.get(id);
      let result = 'new';
      if (m) {
        if (!m.cancelled) {
          if (onExists === 'keep') return { result: 'kept', dueAt: 0, expiresAt: 0, now: t, deferred: false };
          if (onExists === 'error') return { result: 'exists', dueAt: 0, expiresAt: 0, now: t, deferred: false };
          result = 'replaced';
        }
        if (s.proc.has(id)) {
          dropNext(s, id);
          s.next.set(id, item);
          retag(s, id, item.tags);
          return { result, dueAt, expiresAt: item.expiresAt, now: t, deferred: true };
        }
        drop(s, id, m);
      }
      put(s, item, t);
      return { result, dueAt, expiresAt: item.expiresAt, now: t, deferred: false };
    },

    async cancel(queue, id) {
      const s = q(queue);
      const m = s.meta.get(id);
      const hadNext = dropNext(s, id);
      if (!m || m.cancelled) return hadNext;
      if (s.proc.has(id)) {
        untag(s, id, m.tags);
        m.cancelled = true;
        return 1;
      }
      drop(s, id, m);
      return 1;
    },

    async cancelTag(queue, tag, batch) {
      const s = q(queue);
      const set = s.tags.get(tag);
      const ids = set ? [...set].slice(0, batch) : [];
      let removed = 0;
      for (const id of ids) {
        untag(s, id, [tag]);
        const m = s.meta.get(id);
        const next = s.next.get(id);
        const nextTagged = next && next.tags.includes(tag);
        let counted = nextTagged ? dropNext(s, id) === 1 : false;
        if (m && !m.cancelled && m.tags.includes(tag)) {
          if (s.proc.has(id)) {
            untag(s, id, m.tags);
            if (next && !nextTagged) retag(s, id, next.tags);
            m.cancelled = true;
          } else {
            drop(s, id, m);
          }
          counted = true;
        }
        if (counted) removed += 1;
      }
      const left = s.tags.get(tag);
      return { removed, more: Boolean(left && left.size) };
    },

    async claim(queue, n, visibilityMs) {
      const s = q(queue);
      const t = now();
      for (const [id, deadline] of [...s.proc.entries()]) {
        if (deadline > t) continue;
        const m = s.meta.get(id);
        if (!m || m.cancelled || s.next.has(id)) finish(s, id, m, t);
        else {
          delete m.token;
          s.proc.delete(id);
          s.due.set(id, t);
        }
      }
      const jobs = [];
      if (!s.paused && n > 0) {
        for (const [id, dueAt] of sortedDue(s)) {
          if (jobs.length >= n || dueAt > t) break;
          const m = s.meta.get(id);
          seq += 1;
          m.token = String(seq);
          m.attempts += 1;
          s.due.delete(id);
          s.proc.set(id, t + visibilityMs);
          jobs.push({ id, data: s.data.get(id), token: m.token, attempts: m.attempts, dueAt, expiresAt: m.expiresAt || 0, tags: m.tags.slice(), createdAt: m.createdAt });
        }
      }
      const head = sortedDue(s)[0];
      return { now: t, paused: s.paused, nextInMs: head ? Math.max(0, head[1] - t) : -1, jobs };
    },

    async ack(queue, id, token) {
      return this._finish(queue, id, token, 'ack', 0);
    },

    async nack(queue, id, token, delayMs) {
      return this._finish(queue, id, token, 'nack', delayMs);
    },

    async dead(queue, id, token) {
      return this._finish(queue, id, token, 'dead', 0);
    },

    async _finish(queue, id, token, op, delayMs) {
      const s = q(queue);
      const t = now();
      const m = s.meta.get(id);
      if (!m || m.token !== token || !s.proc.has(id)) return 'conflict';
      if (op === 'dead') {
        const hour = Math.floor(t / HOUR);
        s.dead.set(hour, (s.dead.get(hour) || 0) + 1);
        for (const key of s.dead.keys()) if (key < hour - 24) s.dead.delete(key);
        finish(s, id, m, t);
        return 'ok';
      }
      if (op === 'ack') {
        finish(s, id, m, t);
        return 'ok';
      }
      if (m.cancelled || s.next.has(id)) {
        finish(s, id, m, t);
        return 'cancelled';
      }
      delete m.token;
      s.proc.delete(id);
      s.due.set(id, t + Math.max(0, Math.round(delayMs)));
      return 'ok';
    },

    async stats(queue) {
      const s = q(queue);
      const t = now();
      const head = sortedDue(s)[0];
      const hour = Math.floor(t / HOUR);
      let dead24h = 0;
      for (const [key, value] of s.dead) if (key > hour - 24) dead24h += value;
      return {
        now: t,
        scheduled: s.due.size,
        ready: [...s.due.values()].filter((dueAt) => dueAt <= t).length,
        processing: s.proc.size,
        oldestDueAt: head ? head[1] : null,
        paused: s.paused,
        dead24h,
        replacing: s.next.size,
        stalled: [...s.proc.values()].filter((deadline) => deadline <= t).length
      };
    },

    async histogram(queue, bucketMs, buckets) {
      const s = q(queue);
      const t = now();
      const counts = new Array(buckets).fill(0);
      for (const dueAt of s.due.values()) {
        const index = dueAt <= t ? 0 : Math.floor((dueAt - t) / bucketMs);
        if (index < buckets) counts[index] += 1;
      }
      return { now: t, bucketMs, counts };
    },

    async get(queue, id) {
      const s = q(queue);
      const t = now();
      const m = s.meta.get(id);
      if (!m) {
        const item = s.next.get(id);
        if (!item) return null;
        return { id, now: t, state: 'replacing', dueAt: item.dueAt, expiresAt: item.expiresAt || null, attempts: 0, tags: item.tags.slice(), data: item.data, hasNext: true };
      }
      let state = 'scheduled';
      if (s.proc.has(id)) state = 'processing';
      if (m.cancelled) state = 'cancelled';
      return {
        id,
        now: t,
        state,
        dueAt: s.due.has(id) ? s.due.get(id) : null,
        visibleAt: s.proc.has(id) ? s.proc.get(id) : null,
        expiresAt: m.expiresAt || null,
        attempts: m.attempts,
        tags: m.tags.slice(),
        createdAt: m.createdAt || null,
        hasNext: s.next.has(id),
        data: s.data.get(id)
      };
    },

    async byTag(queue, tag, limit) {
      const set = q(queue).tags.get(tag);
      const ids = set ? [...set] : [];
      return { total: ids.length, ids: ids.slice(0, limit).sort() };
    },

    async setPaused(queue, paused) {
      q(queue).paused = Boolean(paused);
    },

    async runNow(queue, id) {
      const s = q(queue);
      if (!s.due.has(id)) return null;
      const t = now();
      s.due.set(id, t);
      return t;
    },

    async reschedule(queue, id, atMs) {
      const s = q(queue);
      if (!s.due.has(id)) return null;
      const t = now();
      const dueAt = Math.max(t, Math.round(atMs));
      const m = s.meta.get(id);
      if (m.expiresAt) m.expiresAt += dueAt - s.due.get(id);
      s.due.set(id, dueAt);
      return dueAt;
    }
  });
}

module.exports = { createMemoryStore };
