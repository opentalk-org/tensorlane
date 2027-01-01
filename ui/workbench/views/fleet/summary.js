// Fleet header: coordinator scheduler capacity, and the live run on the
// branch head (progress and Cancel).
import { h, icon } from '../../lib/h.js'
import { state } from '../../lib/store.js'
import { live, load } from '../../host.js'
import { cancelRun, mayRun } from '../../launch.js'
import { count, compact, short } from '../../lib/format.js'
import { rows } from '../runs/commits.js'
import { dialog } from '../../shell/dialog.js'
import { toast } from '../../shell/toast.js'
import { meter, pair } from './meter.js'

/** A labelled reading on one line: the summary strip and a node's counters. */
export const fact = (label, ...value) => h('span.fleet-fact', h('span.faint', label), ...value)
/** A number that is quiet at zero. */
export function reading(n, fmt = count) {
  const text = fmt(n)
  return h('span.num', { class: /^0\D*$/.test(text) ? 'faint' : '' }, text)
}
export const duration = ms => {
  if (ms == null) return '-'
  const s = Math.round(ms / 1000)
  if (s < 60) return s + 's'
  if (s < 3600) return `${Math.floor(s / 60)}m ${s % 60}s`
  return `${Math.floor(s / 3600)}h ${Math.floor(s / 60) % 60}m`
}

/** Scheduler capacity (slots are admission permits, not CPU use) and work,
 *  any services and telemetry the server reports, then the coordinator. */
export function summary(r, extra = []) {
  const busy = r.execution_slots - r.available_slots
  const hl = r.health || {}
  return h('div.fleet-strip',
    fact('Execution slots', meter(busy, r.execution_slots), pair(busy, r.execution_slots, count)),
    fact('Active runs', reading(hl.active_runs)),
    fact('Active queries', meter(hl.active_queries, r.query_slots), pair(hl.active_queries, r.query_slots, count)),
    r.recovery && fact('Recovery', r.recovery.stalled_runs ? h('span.bad', count(r.recovery.stalled_runs), ' stalled') : h('span.faint', 'no stalled runs')),
    ...extra,
    fact('Coordinator', h('code', { title: 'store ' + (hl.store ?? '') }, short(hl.store)), h('span.faint', 'term ', count(hl.owner_term))))
}

/** The live run on the branch head: progress, its leases and Cancel. Nothing when idle. */
export function activeRun(r) {
  const run = state.run
  if (!run) return null
  const p = run.progress, t = run.live
  const known = rows().find(c => c.run_id === p.run)
  const title = run.run_message || known?.title || 'Run ' + short(p.run)
  if (!live(run)) return null
  const held = Object.entries(run.workers || {}).filter(([, n]) => n > 0)
  const others = Math.max(0, (r.health?.active_runs ?? 1) - 1)
  return h('div.fleet-run#job',
    h('i.dot.running'), h('strong', { title }, title), h('code.faint', short(p.run)),
    t?.stalled && h('span.fleet-tag.bad', icon('alert'), 'stalled'),
    h('span.fleet-sep'),
    h('span', h('b.num', count(p.completed_rows)), ' rows'),
    p.prefetched_rows ? h('span.faint', count(p.prefetched_rows), ' prefetched') : null,
    p.failed_rows ? h('span.bad', count(p.failed_rows), ' failed') : null,
    t && h('span', h('b.num', `${count(t.completed_stages)}/${count(t.completed_stages + t.pending_stages)}`), ' stages'),
    t && h('span.faint', compact(Math.round(t.rows_per_s_5m)), ' rows/s'),
    t && h('span.faint', duration(t.elapsed_ms), t.stage_eta_s != null ? `, stage ETA ${duration(t.stage_eta_s * 1000)}` : ''),
    h('span.fleet-sep'),
    h('span', h('b.num', count(run.leases)), ' leases on ', h('b.num', count(held.length)), held.length === 1 ? ' node' : ' nodes'),
    others ? h('span.faint', `+${others} other ${others === 1 ? 'run' : 'runs'}`) : null,
    h('span.grow'),
    !state.commit && mayRun() && h('button.btn.danger.small#cancel-run', { onClick: () => cancel(p.run) }, icon('stop'), 'Cancel'))
}

function cancel(id) {
  const { branch, commit } = state.data
  const confirm = h('button.btn.danger#confirm-cancel', {
    onClick: async () => {
      confirm.disabled = true
      try {
        const stopped = await cancelRun(id)
        d.close()
        toast(stopped ? 'Cancellation requested' : 'Run already finishing')
        load()
      } catch (e) { confirm.disabled = false; toast(e.message, 'error') }
    },
  }, 'Cancel run')
  const d = dialog('Cancel run', h('p', h('code', short(id)), ' on ', h('strong', branch)),
    h('div.row', h('span.grow'), confirm))
}
