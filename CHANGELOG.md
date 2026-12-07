# Changelog

## 1.0.1 - 2026-12-07

- Restore README metadata for npm and the Node-RED Flow Library.

## 1.0.0 - 2026-12-07

- First stable release of the Jobs palette.
- Validated against Kit 1.5.0 and ioredis 6.1.1, including a local 1M-job load test.

## 1.0.0-alpha.1 - 2026-12-07

First implementation of the TZ "@redkern/node-red-jobs".

- Preserve deferred replacements whose tags do not match a tag cancellation.
- Make palette colors readable by the Node-RED Flow Library.
- Check exact job IDs in both load-test phases and exclude latency-test acknowledgements from drain throughput.
- Nodes: `redkern-jobs-queue`, `redkern-jobs-schedule`, `redkern-jobs-cancel`, `redkern-jobs-worker`, `redkern-jobs-ack`, `redkern-jobs-inspect`.
- Redis store on the kit delayedQueue key layout with jobs extensions: deferred replace of in-flight jobs, cancelled-in-flight marker, pause flag, hourly dead counters, stats with lag and a due histogram. One Lua script, Redis `TIME`, one hash slot per queue, no TTL on job keys.
- Worker: leaderless claim, batch and concurrency backpressure, visibility redelivery, ack/nack with kit backoff, `dead` output for `expired`, `max_attempts`, `corrupt`; `completion: auto`.
- Scheduling by delay, absolute time or the scheduler time gate `nextOpenAt`, with jitter, job id templates, `onExists`, TTL and up to 8 tag templates.
- Editor: labels, pre-deploy checks, jobs sidebar with search, run now, reschedule, cancel, pause and resume.
- Admin routes with read, write and data permissions and audit lines; metrics through the kit metrics source and the internal listener on 9557; Grafana dashboard and PrometheusRule.
- `@redkern/node-red-jobs/testing`: in-memory store with a virtual clock, same contract suite as Redis.
- `scripts/load-test.js` (`npm run test:load`): 1M-job load test with a steady window scheduled after loading, exact delivery/duplicate checks, run-scoped cleanup (no database flush), and optional `STEADY_ONLY=1`.
