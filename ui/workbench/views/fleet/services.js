// Fleet additions: Online Services (serving actors and warm op replicas, bounded
// queues, shadow logging, Scale and Drain) and telemetry readings (/metrics, OTLP
// collector health, active streaming `loop` metrics).
import { h, icon } from '../../lib/h.js'
import { fact, reading } from './summary.js'
import { meter, pair } from './meter.js'
import { db } from '../../host.js'
import { toast } from '../../shell/toast.js'
import { bytes, count } from '../../lib/format.js'

const MAX_IN_FLIGHT = 64
const MAX_RETAINED = 64 << 20

/** Telemetry for the summary strip. Only what the server reported: no
 *  telemetry answer means nothing here, never a guessed "not configured". */
export function telemetryFacts(telemetry) {
  if (!telemetry) return []
  const otlp = telemetry.otlp
  const loop = (telemetry.recent_loop_metrics || []).at(-1)
  const hits = telemetry.cache_hits ?? 0, lookups = hits + (telemetry.cache_misses ?? 0)
  return [
    telemetry.total_commits != null && fact('Cache hits',
      h('span.num', { class: lookups ? '' : 'faint' }, lookups ? `${Math.round(100 * hits / lookups)}%` : '—'),
      h('span.faint', `${count(hits)} of ${count(lookups)}`)),
    loop && fact('Loop ' + loop.op,
      h('span.num', 'iter ', count(loop.iteration)),
      Object.entries(loop.metrics || {}).map(([k, v]) => h('span.faint', `${k} ${Number(v).toFixed(3)}`))),
    telemetry.metrics_url && fact('Prometheus',
      h('code.fleet-url', { title: telemetry.metrics_url }, telemetry.metrics_url),
      h('button.btn.ghost.icon', {
        title: 'Copy scrape URL',
        onClick: async () => { await navigator.clipboard?.writeText(telemetry.metrics_url); toast('Copied') },
      }, icon('copy'))),
    otlp && fact('OTLP export',
      h('i.dot', { class: !otlp.endpoint ? 'idle' : otlp.healthy === false ? 'failed' : 'succeeded' }),
      otlp.endpoint ? (otlp.healthy === false ? 'degraded' : 'connected') : 'off',
      otlp.dropped_batches > 0 && h('span.bad', `${count(otlp.dropped_batches)} dropped`)),
  ].filter(Boolean)
}

/** How many services run, for the summary strip; null when the server did not answer. */
export const serviceFact = services => services && fact('Online services', reading(services.length))

export function onlineServicesTable(services, onRefresh) {
  async function scale(svc) {
    const next = window.prompt(`Replica count for ${svc.name}:`, String(svc.replicas ?? 1))
    if (next == null) return
    const replicas = Number(next)
    if (!Number.isInteger(replicas) || replicas < 0) return toast('Enter a non-negative integer replica count', 'error')
    try {
      await db().service(svc.name).scale(replicas)
      toast(`Scaled ${svc.name} to ${replicas} replicas`)
      onRefresh()
    } catch (e) { toast(`Scale failed: ${e.message}`, 'error') }
  }

  async function drain(svc) {
    try {
      await db().service(svc.name).drain()
      toast(`Drain requested for ${svc.name}`)
      onRefresh()
    } catch (e) { toast(`Drain failed: ${e.message}`, 'error') }
  }

  return h('table.fleet-nodes.fleet-services',
    h('thead', h('tr', ['Online service', 'Pool', 'Replicas', 'QPS', 'p50 / p99', 'In flight', 'Retained', 'Shadow log', ''].map(x => h('th', x)))),
    h('tbody', services.map(s => h('tr',
      h('td', h('span.fleet-name', icon('actor', 'fleet-srv'), s.name)),
      h('td', h('span.pill', s.pool_label || 'serving')),
      h('td.num', count(s.replicas)),
      h('td.num', `${Number(s.qps || 0).toFixed(1)}/s`),
      h('td.num', `${Number(s.p50_ms || 0).toFixed(1)} / ${Number(s.p99_ms || 0).toFixed(1)} ms`),
      h('td.fleet-cap', meter(s.in_flight || 0, MAX_IN_FLIGHT, true), pair(s.in_flight || 0, MAX_IN_FLIGHT, count)),
      h('td.fleet-cap', meter(s.retained_bytes || 0, MAX_RETAINED, true), pair(s.retained_bytes || 0, MAX_RETAINED, bytes)),
      h('td.num', s.shadow_target
        ? [s.shadow_target, h('span.faint', `  flushed ${count(s.shadow_flushed || 0)}`),
          s.shadow_dropped > 0 && h('span.bad', `  dropped ${count(s.shadow_dropped)}`)]
        : h('span.faint', '—')),
      h('td', h('div.fleet-svc-actions',
        h('button.btn.outline.small', { onClick: () => scale(s) }, 'Scale'),
        h('button.btn.ghost.danger.small', { onClick: () => drain(s) }, 'Drain')))))))
}
