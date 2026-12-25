// Run info in the drawer: the selected run's commit record, and live progress on the head.
import { h } from '../lib/h.js'
import { state } from '../lib/store.js'
import { runStatus, live, revisionOf, LOCAL } from '../host.js'
import { count, when } from '../lib/format.js'
import { model } from '../graph/model.js'
import { rows as runs } from './runs/commits.js'

export function runInfo() {
  const d = state.data
  if (!d) return null
  // Local changes have no run record: they are the checkout, planned against the head.
  const local = revisionOf(d) === LOCAL
  const c = local ? {} : runs().find(x => x.commit === d.commit) || {}
  const run = d.commit === d.head && !local && (d.mode === 'live' || !live(state.run)) ? state.run : null
  const names = new Map(model(d).cards.flatMap(x => [[x.op?.id, x.title], [x.row?.node, x.title]]).filter(([k]) => k))
  const targets = (c.targets || []).map(t => names.get(t) || names.get(t.split('.')[0]) || t)
  const rows = [
    ['Run ID', c.run_id], ['Message', c.run_message], ['Status', run ? runStatus(run.progress) : c.status],
    ['Created', c.created_at && when(c.created_at)], ['Branch', d.branch], ['Commit', local ? 'none (Local changes)' : d.commit],
    ['Planned against', local && d.head], ['Parent', c.parent],
    ['Git commit', !local && d.git_sha], ['Rows completed', c.completed_rows != null && count(c.completed_rows)],
    ['Leases', c.leases != null && count(c.leases)], ['Targets', targets.join(', ')],
    ['Keeps', c.keeps && Object.keys(c.keeps).length ? JSON.stringify(c.keeps) : ''],
    ['Plan', run?.plan_hash], ['Cached', run?.cached != null && count(run.cached)],
    ['Failed rows', run?.progress?.failed_rows ? count(run.progress.failed_rows) : ''],
    ['Head', local ? '' : d.commit === d.head ? 'yes' : 'no (historical, read-only)'],
  ].filter(([, v]) => v !== undefined && v !== null && v !== '' && v !== false)
  return h('div.meta-wrap',
    run?.error && h('div.err-box', typeof run.error === 'string' ? run.error : JSON.stringify(run.error, null, 2)),
    h('div.meta-grid', rows.map(([k, v]) => h('div.meta-row', h('div.mk', k), h('div.mv', String(v))))))
}
