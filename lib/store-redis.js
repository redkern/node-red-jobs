'use strict';

// JOB-Q-1..3: Redis store for jobs. Keys and the meta format are the kit
// delayedQueue layout (KIT-CRD-6): <base>:due, <base>:proc, <base>:data,
// <base>:meta, <base>:tag:<tag>, <base>:seq, so kit `delayedQueue(base).stats()`
// reads the same queue. Jobs adds <base>:next (replacement waiting for an
// in-flight job), <base>:paused and <base>:dead (hourly dead counters).
// Every key lives under one hash tag `redkern:job:{<queue>}` and has no TTL
// (JOB-Q-2). All time comes from Redis TIME (JOB-Q-3).

const { keyBase } = require('./keys.js');

const LUA = `
local function now_ms()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

local base = KEYS[1]
local K_DUE, K_PROC, K_DATA, K_META = base .. ':due', base .. ':proc', base .. ':data', base .. ':meta'
local K_NEXT, K_PAUSED, K_DEAD, K_SEQ = base .. ':next', base .. ':paused', base .. ':dead', base .. ':seq'

local function untag(id, tags)
  for _, tag in ipairs(tags or {}) do redis.call('SREM', base .. ':tag:' .. tag, id) end
end

local function retag(id, tags)
  for _, tag in ipairs(tags or {}) do redis.call('SADD', base .. ':tag:' .. tag, id) end
end

local function meta_of(id)
  local raw = redis.call('HGET', K_META, id)
  if not raw then return nil end
  return cjson.decode(raw)
end

local function put(item, now)
  local m = { tags = item.tags, attempts = 0, createdAt = item.createdAt or now }
  if item.expiresAt and item.expiresAt > 0 then m.expiresAt = item.expiresAt end
  redis.call('HSET', K_META, item.id, cjson.encode(m))
  redis.call('HSET', K_DATA, item.id, item.data)
  redis.call('ZADD', K_DUE, item.dueAt, item.id)
  retag(item.id, item.tags)
end

local function drop(id, m)
  untag(id, m and m.tags)
  redis.call('ZREM', K_DUE, id)
  redis.call('ZREM', K_PROC, id)
  redis.call('HDEL', K_DATA, id)
  redis.call('HDEL', K_META, id)
end

local function drop_next(id)
  local raw = redis.call('HGET', K_NEXT, id)
  if not raw then return 0 end
  local item = cjson.decode(raw)
  local m = meta_of(id)
  local keep = {}
  if m then for _, t in ipairs(m.tags or {}) do keep[t] = true end end
  for _, tag in ipairs(item.tags or {}) do
    if not keep[tag] or (m and m.cancelled) then redis.call('SREM', base .. ':tag:' .. tag, id) end
  end
  redis.call('HDEL', K_NEXT, id)
  return 1
end

-- finish an in-flight job and promote a waiting replacement (JOB-SCH-2)
local function finish(id, m, now)
  drop(id, m)
  local raw = redis.call('HGET', K_NEXT, id)
  if raw then
    redis.call('HDEL', K_NEXT, id)
    put(cjson.decode(raw), now)
  end
end

local function dead_count(now)
  local hour = math.floor(now / 3600000)
  redis.call('HINCRBY', K_DEAD, tostring(hour), 1)
  for _, field in ipairs(redis.call('HKEYS', K_DEAD)) do
    if tonumber(field) < hour - 24 then redis.call('HDEL', K_DEAD, field) end
  end
end

local function dead_sum(now)
  local hour = math.floor(now / 3600000)
  local total = 0
  local flat = redis.call('HGETALL', K_DEAD)
  for i = 1, #flat, 2 do
    if tonumber(flat[i]) > hour - 24 then total = total + tonumber(flat[i + 1]) end
  end
  return total
end

local op = ARGV[1]
local now = now_ms()

if op == 'schedule' then
  local item = cjson.decode(ARGV[2])
  local onExists = ARGV[3]
  if item.atMs then item.dueAt = item.atMs else item.dueAt = now + item.delayMs end
  if item.dueAt < now then item.dueAt = now end
  if item.ttlMs and item.ttlMs > 0 then item.expiresAt = item.dueAt + item.ttlMs else item.expiresAt = 0 end
  item.createdAt = now
  local m = meta_of(item.id)
  local result = 'new'
  local deferred = 0
  if m then
    if m.cancelled then
      result = 'new'
    else
      if onExists == 'keep' then return { 'kept', 0, 0, now, 0 } end
      if onExists == 'error' then return { 'exists', 0, 0, now, 0 } end
      result = 'replaced'
    end
    if redis.call('ZSCORE', K_PROC, item.id) then
      drop_next(item.id)
      redis.call('HSET', K_NEXT, item.id, cjson.encode(item))
      retag(item.id, item.tags)
      return { result, item.dueAt, item.expiresAt, now, 1 }
    end
    drop(item.id, m)
  end
  put(item, now)
  return { result, item.dueAt, item.expiresAt, now, deferred }
end

if op == 'cancel' then
  local id = ARGV[2]
  local m = meta_of(id)
  local had_next = drop_next(id)
  if not m then return had_next end
  if m.cancelled then return had_next end
  if redis.call('ZSCORE', K_PROC, id) then
    untag(id, m.tags)
    m.cancelled = true
    redis.call('HSET', K_META, id, cjson.encode(m))
    return 1
  end
  drop(id, m)
  return 1
end

if op == 'cancelTag' then
  local tag, batch = ARGV[2], tonumber(ARGV[3])
  local key = base .. ':tag:' .. tag
  local ids = redis.call('SRANDMEMBER', key, batch)
  local removed = 0
  for _, id in ipairs(ids) do
    redis.call('SREM', key, id)
    local m = meta_of(id)
    local next_raw = redis.call('HGET', K_NEXT, id)
    local next_item = next_raw and cjson.decode(next_raw) or nil
    local next_tagged = false
    if next_item then
      for _, t in ipairs(next_item.tags or {}) do if t == tag then next_tagged = true end end
    end
    local counted = next_tagged and drop_next(id) == 1 or false
    if m and not m.cancelled then
      local tagged = false
      for _, t in ipairs(m.tags or {}) do if t == tag then tagged = true end end
      if tagged then
        if redis.call('ZSCORE', K_PROC, id) then
          untag(id, m.tags)
          if next_item and not next_tagged then retag(id, next_item.tags) end
          m.cancelled = true
          redis.call('HSET', K_META, id, cjson.encode(m))
        else
          drop(id, m)
        end
        counted = true
      end
    end
    if counted then removed = removed + 1 end
  end
  return { removed, redis.call('SCARD', key) }
end

if op == 'claim' then
  local n, visibility = tonumber(ARGV[2]), tonumber(ARGV[3])
  -- JOB-WRK-6: return jobs whose visibility deadline passed
  local expired = redis.call('ZRANGEBYSCORE', K_PROC, '-inf', now, 'LIMIT', 0, 1000)
  for _, id in ipairs(expired) do
    local m = meta_of(id)
    if (not m) or m.cancelled or redis.call('HEXISTS', K_NEXT, id) == 1 then
      finish(id, m, now)
    else
      m.token = nil
      redis.call('HSET', K_META, id, cjson.encode(m))
      redis.call('ZREM', K_PROC, id)
      redis.call('ZADD', K_DUE, now, id)
    end
  end
  local paused = redis.call('EXISTS', K_PAUSED)
  local out = {}
  if paused == 0 and n > 0 then
    local ids = redis.call('ZRANGEBYSCORE', K_DUE, '-inf', now, 'WITHSCORES', 'LIMIT', 0, n)
    for i = 1, #ids, 2 do
      local id = ids[i]
      local m = meta_of(id)
      if not m then
        redis.call('ZREM', K_DUE, id)
      else
        local token = tostring(redis.call('INCR', K_SEQ))
        m.token = token
        m.attempts = (m.attempts or 0) + 1
        redis.call('HSET', K_META, id, cjson.encode(m))
        redis.call('ZREM', K_DUE, id)
        redis.call('ZADD', K_PROC, now + visibility, id)
        out[#out + 1] = cjson.encode({ id = id, data = redis.call('HGET', K_DATA, id), token = token,
          attempts = m.attempts, dueAt = tonumber(ids[i + 1]), expiresAt = m.expiresAt or 0,
          tags = m.tags, createdAt = m.createdAt or 0 })
      end
    end
  end
  local nextIn = -1
  local head = redis.call('ZRANGE', K_DUE, 0, 0, 'WITHSCORES')
  if head[2] then nextIn = math.max(0, tonumber(head[2]) - now) end
  return { now, paused, nextIn, out }
end

if op == 'ack' or op == 'nack' or op == 'dead' then
  local id, token = ARGV[2], ARGV[3]
  local m = meta_of(id)
  if (not m) or m.token ~= token or not redis.call('ZSCORE', K_PROC, id) then return 'conflict' end
  if op == 'dead' then
    dead_count(now)
    finish(id, m, now)
    return 'ok'
  end
  if op == 'ack' then
    finish(id, m, now)
    return 'ok'
  end
  if m.cancelled or redis.call('HEXISTS', K_NEXT, id) == 1 then
    finish(id, m, now)
    return 'cancelled'
  end
  m.token = nil
  redis.call('HSET', K_META, id, cjson.encode(m))
  redis.call('ZREM', K_PROC, id)
  redis.call('ZADD', K_DUE, now + tonumber(ARGV[4]), id)
  return 'ok'
end

if op == 'stats' then
  local head = redis.call('ZRANGE', K_DUE, 0, 0, 'WITHSCORES')
  local oldest = -1
  if head[2] then oldest = tonumber(head[2]) end
  return { now, redis.call('ZCARD', K_DUE), redis.call('ZCOUNT', K_DUE, '-inf', now),
    redis.call('ZCARD', K_PROC), oldest, redis.call('EXISTS', K_PAUSED), dead_sum(now),
    redis.call('HLEN', K_NEXT), redis.call('ZCOUNT', K_PROC, '-inf', now) }
end

if op == 'histogram' then
  local bucket, count = tonumber(ARGV[2]), tonumber(ARGV[3])
  local out = { now }
  for i = 0, count - 1 do
    local from = now + i * bucket
    local to = from + bucket
    local lo = tostring(from)
    if i == 0 then lo = '-inf' end
    out[#out + 1] = redis.call('ZCOUNT', K_DUE, lo, '(' .. to)
  end
  return out
end

if op == 'get' then
  local id = ARGV[2]
  local m = meta_of(id)
  local nextRaw = redis.call('HGET', K_NEXT, id)
  if not m then
    if nextRaw then return { now, 'replacing', nextRaw } end
    return { now }
  end
  local state = 'scheduled'
  local score = redis.call('ZSCORE', K_DUE, id)
  local deadline = redis.call('ZSCORE', K_PROC, id)
  if deadline then state = 'processing' end
  if m.cancelled then state = 'cancelled' end
  m.token = nil
  m.dueAt = tonumber(score or -1)
  m.visibleAt = tonumber(deadline or -1)
  m.hasNext = nextRaw ~= false and nextRaw ~= nil
  return { now, state, cjson.encode(m), redis.call('HGET', K_DATA, id) }
end

if op == 'tag' then
  local tag, limit = ARGV[2], tonumber(ARGV[3])
  local key = base .. ':tag:' .. tag
  return { redis.call('SCARD', key), redis.call('SRANDMEMBER', key, limit) }
end

if op == 'pause' then
  if ARGV[2] == '1' then redis.call('SET', K_PAUSED, tostring(now)) else redis.call('DEL', K_PAUSED) end
  return 1
end

if op == 'move' then
  local id, mode, value = ARGV[2], ARGV[3], tonumber(ARGV[4])
  if not redis.call('ZSCORE', K_DUE, id) then return -1 end
  local dueAt = now
  if mode == 'at' then dueAt = math.max(now, value) end
  local m = meta_of(id)
  if m and m.expiresAt and mode == 'at' then
    local old = tonumber(redis.call('ZSCORE', K_DUE, id))
    m.expiresAt = m.expiresAt + (dueAt - old)
    redis.call('HSET', K_META, id, cjson.encode(m))
  end
  redis.call('ZADD', K_DUE, dueAt, id)
  return dueAt
end

return redis.error_reply('unknown op ' .. tostring(op))
`;

const COMMAND = 'redkernJobs1';

function bool(value) {
  return value === 1 || value === '1';
}

/**
 * @param {any} client ioredis client or cluster (role shared)
 */
function createRedisStore(client) {
  if (!client || typeof client.defineCommand !== 'function') throw new TypeError('ioredis client is required');
  if (typeof client[COMMAND] !== 'function') client.defineCommand(COMMAND, { lua: LUA, numberOfKeys: 1 });
  const call = (queue, ...args) => client[COMMAND](keyBase(queue), ...args);

  return Object.freeze({
    kind: 'redis',

    async schedule(queue, { id, delayMs, atMs, ttlMs, data, tags, onExists }) {
      const item = { id, data, tags, ttlMs };
      if (atMs !== undefined) item.atMs = atMs;
      else item.delayMs = delayMs;
      const [result, dueAt, expiresAt, now, deferred] = await call(queue, 'schedule', JSON.stringify(item), onExists);
      return { result, dueAt: Number(dueAt), expiresAt: Number(expiresAt), now: Number(now), deferred: bool(deferred) };
    },

    async cancel(queue, id) {
      return Number(await call(queue, 'cancel', id));
    },

    async cancelTag(queue, tag, batch) {
      const [removed, left] = await call(queue, 'cancelTag', tag, batch);
      return { removed: Number(removed), more: Number(left) > 0 };
    },

    async claim(queue, n, visibilityMs) {
      const [now, paused, nextIn, rows] = await call(queue, 'claim', n, visibilityMs);
      return {
        now: Number(now),
        paused: bool(paused),
        nextInMs: Number(nextIn),
        jobs: rows.map((row) => {
          const job = JSON.parse(row);
          if (!Array.isArray(job.tags)) job.tags = [];
          return job;
        })
      };
    },

    async ack(queue, id, token) {
      return call(queue, 'ack', id, token);
    },

    async nack(queue, id, token, delayMs) {
      return call(queue, 'nack', id, token, Math.max(0, Math.round(delayMs)));
    },

    async dead(queue, id, token) {
      return call(queue, 'dead', id, token);
    },

    async stats(queue) {
      const [now, scheduled, ready, processing, oldest, paused, dead24h, replacing, stalled] = await call(queue, 'stats');
      return {
        now: Number(now),
        scheduled: Number(scheduled),
        ready: Number(ready),
        processing: Number(processing),
        oldestDueAt: Number(oldest) < 0 ? null : Number(oldest),
        paused: bool(paused),
        dead24h: Number(dead24h),
        replacing: Number(replacing),
        stalled: Number(stalled)
      };
    },

    async histogram(queue, bucketMs, buckets) {
      const [now, ...counts] = await call(queue, 'histogram', bucketMs, buckets);
      return { now: Number(now), bucketMs, counts: counts.map(Number) };
    },

    async get(queue, id) {
      const [now, state, raw, data] = await call(queue, 'get', id);
      if (!state) return null;
      if (state === 'replacing') {
        const item = JSON.parse(raw);
        return { id, now: Number(now), state, dueAt: item.dueAt, expiresAt: item.expiresAt || null, attempts: 0, tags: item.tags || [], data: item.data, hasNext: true };
      }
      const m = JSON.parse(raw);
      return {
        id,
        now: Number(now),
        state,
        dueAt: m.dueAt >= 0 ? m.dueAt : null,
        visibleAt: m.visibleAt >= 0 ? m.visibleAt : null,
        expiresAt: m.expiresAt || null,
        attempts: m.attempts || 0,
        tags: Array.isArray(m.tags) ? m.tags : [],
        createdAt: m.createdAt || null,
        hasNext: Boolean(m.hasNext),
        data
      };
    },

    async byTag(queue, tag, limit) {
      const [total, ids] = await call(queue, 'tag', tag, limit);
      return { total: Number(total), ids: ids.slice().sort() };
    },

    async setPaused(queue, paused) {
      await call(queue, 'pause', paused ? '1' : '0');
    },

    async runNow(queue, id) {
      const dueAt = Number(await call(queue, 'move', id, 'now', 0));
      return dueAt < 0 ? null : dueAt;
    },

    async reschedule(queue, id, atMs) {
      const dueAt = Number(await call(queue, 'move', id, 'at', Math.round(atMs)));
      return dueAt < 0 ? null : dueAt;
    }
  });
}

module.exports = { createRedisStore, LUA };
