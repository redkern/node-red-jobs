# @redkern/node-red-jobs

Durable delayed one-off jobs for Node-RED. "Send a push 2 hours after the trip" survives a pod restart, can be cancelled by tag, and is processed by Redis-backed workers across the cluster. Calendar schedules (cron, "every day") stay in the scheduler palette.

> **Status:** `1.0.0-alpha.1` is a prerelease; the stable release is pending.

## Requirements

- Node.js 22 or newer, Node-RED 4.1 to 5.x
- Redis 6.2 or newer, standalone or Cluster (all keys of a queue share one hash slot)
- `@redkern/node-red-kit` `^1.5.0` and `ioredis` `^6.1.1` are installed with the palette

## Install

```sh
npm install @redkern/node-red-jobs@1.0.0-alpha.1
```

Import `examples/review-push.json` for a working flow (set `REDIS_HOST`).

## Nodes

| Node | Ports | What it does |
| --- | --- | --- |
| `redkern-jobs-queue` | config | Redis connection, queue name, visibility, TTL, retry policy, msg size limit |
| `redkern-jobs-schedule` | 1 / 1 | Stores the msg as a job due at time T under a `jobId` |
| `redkern-jobs-cancel` | 1 / 1 | Cancels by `jobId` or every job of the queue with a tag |
| `redkern-jobs-worker` | 0 / 2 | Sends due jobs to `due`; expired, exhausted or corrupt jobs to `dead` |
| `redkern-jobs-ack` | 1 / 0 | Acks or nacks a job from the worker |
| `redkern-jobs-inspect` | 1 / 1 | Stats, a job by id, jobs by tag, pause and resume |

The palette writes only `msg.redkern.jobs`:

```js
msg.redkern.jobs = { queue, jobId, token, dueAt, scheduledAt, attempt, tags, reason }
```

The worker restores the stored msg whole (`payload`, `topic` and the rest), so the flow after the worker sees the msg that came into schedule.

## Quick start

```
[trip completed] → [schedule: review-push, +2 h, id review:{{payload.tripId}}, tag rider:{{payload.riderId}}]
[new trip]       → [cancel: tag rider:{{payload.riderId}}]
[worker] ─due→ [send push] → [ack]
         └dead→ [store it: DLQ stream, Kafka, log]
```

## Scheduling

- **When:** `delay` (number and unit, from the node or msg), `at` (ISO 8601 or epoch ms from msg), or `nextOpenAt` (from `msg.redkern.scheduler.nextOpenAt`, set by the scheduler time gate). A time in the past means now. `jitterMs` adds a random 0..N ms.
- **Job id:** random UUID, template (`review:{{payload.tripId}}`), msg property or fixed string, up to 200 bytes. With the same id, `onExists` is `replace` (default: new time and msg), `keep`, or `error` (`JOB_EXISTS`). A job that is running is not replaced: the replacement waits and starts after its ack. `msg.redkern.jobs.result` is `new`, `replaced` or `kept`.
- **TTL:** `expiresAt = dueAt + ttl` (default 6 h). A job claimed after `expiresAt` goes to `dead` with `reason: expired`.
- **Tags:** up to 8 templates per node. Tag cancel runs in batches of 500 and affects only the running job or deferred replacement whose tags match. A running job that is cancelled keeps running: its ack passes and a nack does not requeue it.
- **msg size:** stored as JSON, Buffers as base64; `req`, `res`, functions and cycles are dropped with a warning. More than `maxMsgBytes` (default 64 KB) is `JOB_TOO_LARGE`. Store ids, read the data in the worker flow.

Errors reach a catch node with the code first in the message: `JOB_TOO_LARGE`, `JOB_EXISTS`, `JOB_TEMPLATE_MISSING`, `JOB_TIME_INVALID`, `JOB_ID_INVALID`, `JOB_TAG_INVALID`, `JOB_DISABLED`.

## Delivery guarantees

- Every pod runs the worker, there is no leader. One Lua script claims due jobs atomically (`batchSize`, default 10) and moves them to processing with a token and a visibility deadline (default 5 min). A full batch triggers the next claim at once; an empty queue waits until the nearest `dueAt`, at most `pollMs`.
- `concurrency` (default 10) caps jobs in flight per pod. While it is full the pod claims nothing and other pods take the work.
- `completion: ack` (default) waits for the ack node: **at-least-once**. A pod that dies with jobs in flight loses nothing: after visibility any pod gets them again with `attempt + 1`. Make the flow idempotent or dedupe with flow-control by `jobId`. `completion: auto` acks right after send: at-most-once.
- nack returns the job with `attempt + 1` after kit `backoff` (30 s to 30 min, full jitter) or `msg.retryAfterMs`. After `maxAttempts` (default 5) the job goes to `dead` with `reason: max_attempts` and is deleted from Redis. Where to keep it is up to the flow.
- A stale token on ack or nack (the job was redelivered) logs a warning and counts `redkern_jobs_conflicts_total`.
- Pause (sidebar, admin route or `msg.control` on inspect) stops claims on all pods. Jobs accumulate and are not lost.

## Quiet hours with the scheduler palette

The scheduler time gate decides "not now" and sets `msg.redkern.scheduler.nextOpenAt`. A schedule node with **when the time gate window opens** holds the msg until then. The palettes do not depend on each other: jobs only reads the msg field. So that 08:00 does not fire everything at once, set `jitterMs` on schedule and a rate limit (flow-control) after the worker; the worker itself only has `concurrency`.

Retries in flow-control and journey timers use the kit delayed queue directly and do not need this palette.

## Redis

Keys of a queue: `redkern:job:{<queue>}:due|proc|data|meta|tag:<tag>|seq|next|paused|dead`. The layout is the kit `delayedQueue` contract, so `createCoord(client).delayedQueue('redkern:job:{<queue>}').stats()` reads the same queue.

- Job keys have **no TTL**. With `volatile-lru` on a shared Redis only keys with a TTL are evicted, so a job never disappears silently. The queue node warns on `allkeys-*` policies.
- Jobs survive a Redis restart only to the extent enabled Redis persistence allows. AOF provides stronger write durability; RDB snapshots can lose jobs written after the last successful snapshot. Verify the managed Redis persistence and recovery policy for the deployment.
- Time (`dueAt`, visibility) comes from Redis `TIME`, not from pod clocks.

### Sizing

Load test (from the source directory, `npm run test:load`, 1 000 000 jobs, Redis 7.0, 3 worker processes on 2 vCPU, concurrency 50, batch 10). It uses unique queue names and removes only keys belonging to those queues; it never flushes the Redis database. It still creates substantial temporary load, so run it against staging Redis with enough free memory, not a production workload. `STEADY_ONLY=1` runs the million-job steady-state phase without the subsequent million-job drain; set `BATCH` to test a different worker batch size. Both phases check exact job IDs; steady throughput includes time spent delivering after the scheduled window, and drain throughput excludes the jobs acknowledged by the preliminary claim-latency measurement. Worker warnings or unexpected exits fail the test, and `DRAIN_TIMEOUT_MS` controls the drain timeout (default 900000 ms). Run from the same network location as the Node-RED workers, since Redis round-trip latency materially affects throughput.

On 2026-11-27, a staging Redis 7.2.4 run from this runner (outside the worker VPC) used 469 MiB for 1M jobs (492 bytes/job) and scheduled at 8,039 jobs/s. With concurrency 50 and batch 10, steady delivery reached 283 jobs/s and missed the 500/s target; with batch 50 it delivered all 60,000 jobs at 500/s, with p99 lag 1.8 s and no duplicates. This demonstrates that batch size and Redis network latency materially affect capacity; repeat the benchmark from the actual worker network before release. The run did not include the 1M-job drain phase.

On 2026-12-07, a local run on a 16 GiB laptop with Node.js 26.13.1 and isolated Redis 8.10.1 (persistence disabled), three worker processes, concurrency 50 and batch 50 passed both phases. With 1M jobs in the queue, steady state delivered 60,000/60,000 at 500 jobs/s over 120 s, with no missing, unexpected or duplicate IDs; delivery lag p99 was 65 ms (max 301 ms). In the drain phase, the driver first acknowledged 2,000 jobs for the claim-latency measurement; workers then delivered the remaining 998,000 in 35.028 s (28,491 jobs/s), without missing, unexpected or duplicate IDs. Redis used 456.9 MiB above baseline at 1M jobs. These are local results, not network or persistence guarantees.

On the same day, a repeat with `@redkern/node-red-kit` 1.5.0 and `ioredis` 6.1.1 passed: steady state delivered 60,000/60,000 at 500 jobs/s over 120 s, with p99 lag 8 ms (max 130 ms). After the driver's 2,000 claim-latency acknowledgements, workers delivered the remaining 998,000 in 35.030 s (28,490 jobs/s). Both phases had no missing, unexpected or duplicate IDs.

The table below is a previously recorded baseline from a different environment, not a result reproduced by the staging run above:

| Measure | Result |
| --- | --- |
| Memory at 1M jobs (140-byte msg, 1 tag, 200 000 distinct tags) | 617 MB, 647 bytes per job |
| Schedule rate, one pipelined client | about 33 000 jobs/s |
| claim(10) + ack at 1M due jobs | p50 0.27 ms, p99 0.43 ms (at 2 000 jobs: p50 0.25 ms) |
| Steady 500 jobs/s due with 1M in the queue, 120 s | 60 000 of 60 000 once, delivery lag p99 2 ms, max 14 ms |
| Drain 1M due jobs | 65 s, about 15 400 jobs/s, 0 duplicates, 0 missing |
| Cancel by tag at 1M | 0.14 ms per tag |
| Redis memory after drain | back to baseline |

Rule of thumb: **msg bytes + about 500 bytes per job**, plus about 60 bytes per extra tag. 1 million jobs with a 1 KB msg take about 1.5 GB. Alert on `used_memory` of the shared Redis.

## Editor

- Node labels show the queue and the time: `review-push · +2 h`, `promo · at next window`.
- Pre-deploy checks: schedule for a queue with no worker on the instance, `completion: ack` with no ack node for the queue on the tab, queue `ttl` shorter than `visibility`.
- Sidebar **jobs** (`fa-archive`): every active queue with scheduled, due, processing, lag, dead in 24 h, pause state and a 12 h hourly histogram of due jobs; search by `jobId` or tag with the stored msg, attempts, run now, reschedule and cancel.
- Statuses: `scheduled 3.1k/h`, `due 12/s · lag 0.8s`, `paused · 820 due`, `lag 4m · conc 2/2` (yellow ring above the queue `lagWarnMs`). kit caps status text at 19 characters, so the texts are shorter than in the TZ.

## Admin API

Routes on `httpAdmin` through the kit route registry (`adminAuth` is required; without it they answer 503):

| Route | Permission |
| --- | --- |
| `GET /redkern/jobs/queues` | `redkern.jobs.read` |
| `GET /redkern/jobs/job?queue=&id=` or `&tag=` | `redkern.jobs.read` |
| `GET /redkern/jobs/job-data?queue=&id=` (the stored msg, may hold personal data) | `redkern.jobs.data` |
| `POST /redkern/jobs/run-now`, `/reschedule`, `/cancel`, `/pause`, `/resume` | `redkern.jobs.write` |

Every manual action writes an audit line `[redkern:jobs] [jobs-admin] audit action=...`.

## Metrics

Prometheus text 0.0.4 through the kit metrics source (picked up by the prometheus palette when it is installed) and on the internal listener without it:

- `http://127.0.0.1:9557/redkern/jobs/metrics`, loopback only by default
- with `REDKERN_JOBS_METRICS_TOKEN` (32+ printable characters) the listener binds 0.0.0.0 and needs `Authorization: Bearer <token>`

| Metric | Type |
| --- | --- |
| `redkern_jobs_scheduled_total{queue, result}` | counter |
| `redkern_jobs_cancelled_total{queue}` | counter |
| `redkern_jobs_claimed_total{queue}` | counter |
| `redkern_jobs_acked_total{queue}` | counter |
| `redkern_jobs_nacked_total{queue}` | counter |
| `redkern_jobs_dead_total{queue, reason}` | counter |
| `redkern_jobs_conflicts_total{queue}` | counter |
| `redkern_jobs_due_lag_seconds{queue}` | gauge, now minus the oldest `dueAt` |
| `redkern_jobs_scheduled{queue}`, `redkern_jobs_processing{queue}` | gauge |
| `redkern_jobs_stalled{queue}`, `redkern_jobs_paused{queue}` | gauge |

Queue gauges are read by one pod per 15 s tick (kit `tickLock`), not by every pod. `observability/` has a Grafana dashboard and a `PrometheusRule`: lag over 5 min, dead growing, jobs stuck in processing longer than 2 visibility, queue paused over 1 h.

Trace context (`traceparent` on the msg, `msg.headers` or `msg.otel`) is stored with the job and restored with the msg, so the event that scheduled the action and the action hours later share a trace.

## Configuration

| Env | Default | Meaning |
| --- | --- | --- |
| `REDKERN_JOBS_ENABLED` | `true` | `false` stops workers on this pod (jobs stay in Redis for other pods); schedule and cancel fail to catch with `JOB_DISABLED` |
| `REDKERN_JOBS_INTERNAL_PORT` | `9557` | Internal listener port |
| `REDKERN_JOBS_METRICS_TOKEN` | none | Token for `/redkern/jobs/metrics` on 0.0.0.0 |

Logs are prefixed `[redkern:jobs]`.

## Testing flows

```js
const { createFakeJobs } = require('@redkern/node-red-jobs/testing');
const { clock, store } = createFakeJobs({ start: Date.parse('2026-11-23T20:00:00Z') });
await store.schedule('review-push', { id: 'review:42', delayMs: 2 * 3600000, ttlMs: 0, data, tags: [], onExists: 'replace' });
clock.advance(2 * 3600000); // "push in 2 h" runs in milliseconds
```

The in-memory store passes the same contract suite (`test/contract.js`) as the Redis store.

```sh
npm test                          # unit + contract on the memory store
npm run test:integration          # Redis on 127.0.0.1:6379 (db 13-15), acceptance criteria
JOBS_REDIS_CLUSTER_NODES='[{"host":"127.0.0.1","port":7000}]' node --test test/integration/store-redis-cluster.test.js
npm run verify:requirements       # every JOB-* id is referenced
npx node-red-dev validate
```

## Releases

Version tags run the Node 22/24 CI checks before publishing. Prerelease tags use the GitHub `NPM_BOOTSTRAP_TOKEN` secret and publish to the npm `next` dist-tag. Stable tags publish to npm with Trusted Publishing from the `npm` GitHub environment and create a GitHub Release. Configure the npm trusted publisher for `.github/workflows/release.yml` and the `npm` environment before the stable release. The release workflow can also be run manually to remove `latest` from the bootstrap alpha, provided npm Trusted Publishing has permission to manage dist-tags; it refuses to remove any other version.

## Requirement traceability

| Requirement | Where |
| --- | --- |
| JOB-Q-1..3 | `lib/store-redis.js`, `lib/keys.js`, `test/contract.js` |
| JOB-Q-4, JOB-Q-5 | `lib/codec.js`, `lib/util.js`, `test/unit/lib.test.js` |
| JOB-SCH-1..5 | `nodes/jobs.js` (schedule, cancel), store scripts, contract tests |
| JOB-SCH-6 | no repeating schedules by design: calendar jobs stay in scheduler |
| JOB-WRK-1..7 | `lib/worker.js`, `test/integration/acceptance.test.js` |
| JOB-WRK-3 | worker `completion`, editor check for a missing ack node |
| JOB-INT-1 | schedule `nextOpenAt` mode |
| JOB-INT-2 | `jitterMs` on schedule; rate limit stays in flow-control |
| JOB-INT-3 | scope boundary with scheduler and flow-control, see above |
| JOB-UI-1..3 | `nodes/jobs.html` labels, validators, sidebar; worker statuses |
| JOB-CTL-1, JOB-CTL-2 | `lib/palette.js` routes, `REDKERN_JOBS_ENABLED` |
| JOB-MET-1..3 | `lib/metrics.js`, gauge sampler in `nodes/jobs.js`, `observability/`, `lib/codec.js` trace |
| JOB-NFR-1 | `package.json` engines and dependencies |
| JOB-NFR-2 | sizing above; claim is O(log N) on a sorted set |
| JOB-NFR-3 | `testing.js` subpath with a virtual clock |
| JOB-NR-1 | Node-RED packaging rules, `node-red-dev validate` in CI |

## Security and support

Report vulnerabilities through GitHub Private Vulnerability Reporting or to security@redkern.com. For support, use GitHub issues or support@redkern.com.

## License

Apache-2.0
