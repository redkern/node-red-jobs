'use strict';

// JOB-MET-1: Prometheus text 0.0.4. Counters are per pod; queue gauges come
// only from the pod that won the kit tickLock for the current sample tick.

const CONTENT_TYPE = 'text/plain; version=0.0.4; charset=utf-8';

const COUNTERS = Object.freeze({
  redkern_jobs_scheduled_total: { help: 'Jobs scheduled, by result (new, replaced, kept).', labels: ['queue', 'result'] },
  redkern_jobs_cancelled_total: { help: 'Jobs cancelled by id or tag.', labels: ['queue'] },
  redkern_jobs_claimed_total: { help: 'Jobs claimed by workers on this pod.', labels: ['queue'] },
  redkern_jobs_acked_total: { help: 'Jobs acknowledged on this pod.', labels: ['queue'] },
  redkern_jobs_nacked_total: { help: 'Jobs returned for retry on this pod.', labels: ['queue'] },
  redkern_jobs_dead_total: { help: 'Jobs sent to the dead output, by reason.', labels: ['queue', 'reason'] },
  redkern_jobs_conflicts_total: { help: 'Ack or nack with a stale token.', labels: ['queue'] }
});

const GAUGES = Object.freeze({
  redkern_jobs_due_lag_seconds: 'Now minus the oldest dueAt in the queue, 0 when nothing is due.',
  redkern_jobs_scheduled: 'Jobs waiting in the queue, including due ones.',
  redkern_jobs_processing: 'Jobs claimed and not yet acknowledged.',
  redkern_jobs_stalled: 'Claimed jobs past their visibility deadline that no worker has reclaimed yet.',
  redkern_jobs_paused: '1 when the queue is paused.'
});

function escapeLabel(value) {
  return String(value).replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\n/g, '\\n');
}

function labelText(names, values) {
  return names.map((name, i) => `${name}="${escapeLabel(values[i])}"`).join(',');
}

function createMetrics() {
  const counters = new Map(Object.keys(COUNTERS).map((name) => [name, new Map()]));
  const gauges = new Map(); // queue -> { lag, scheduled, processing }

  return {
    inc(name, labels, by = 1) {
      const series = counters.get(name);
      if (!series) throw new TypeError(`Unknown counter ${name}`);
      const values = COUNTERS[name].labels.map((label) => labels[label] ?? '');
      const key = values.join('\u0000');
      const entry = series.get(key);
      if (entry) entry.value += by;
      else series.set(key, { values, value: by });
    },
    setQueueGauges(queue, stats) {
      if (!stats) {
        gauges.delete(queue);
        return;
      }
      const lagMs = stats.oldestDueAt !== null && stats.oldestDueAt <= stats.now ? stats.now - stats.oldestDueAt : 0;
      gauges.set(queue, { lag: lagMs / 1000, scheduled: stats.scheduled, processing: stats.processing, stalled: stats.stalled || 0, paused: stats.paused ? 1 : 0 });
    },
    counter(name, labels) {
      const values = COUNTERS[name].labels.map((label) => labels[label] ?? '');
      return counters.get(name).get(values.join('\u0000'))?.value || 0;
    },
    render() {
      const lines = [];
      for (const [name, def] of Object.entries(COUNTERS)) {
        lines.push(`# HELP ${name} ${def.help}`, `# TYPE ${name} counter`);
        for (const { values, value } of counters.get(name).values()) {
          lines.push(`${name}{${labelText(def.labels, values)}} ${value}`);
        }
      }
      const field = { redkern_jobs_due_lag_seconds: 'lag', redkern_jobs_scheduled: 'scheduled', redkern_jobs_processing: 'processing', redkern_jobs_stalled: 'stalled', redkern_jobs_paused: 'paused' };
      for (const [name, help] of Object.entries(GAUGES)) {
        lines.push(`# HELP ${name} ${help}`, `# TYPE ${name} gauge`);
        for (const [queue, values] of gauges) lines.push(`${name}{queue="${escapeLabel(queue)}"} ${values[field[name]]}`);
      }
      return `${lines.join('\n')}\n`;
    }
  };
}

module.exports = { createMetrics, CONTENT_TYPE };
