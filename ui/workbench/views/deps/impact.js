// Impact of an upstream checkout: for each scanned consumer, what `tl plan`
// would recompute if its `[deps.override]` pointed at that checkout. The
// owner plans with an in-memory override, at most two consumers at a time,
// and answers within its deadline; nothing is written or run.
import { h, mount, loading, failure } from '../../lib/h.js'
import { count, compact } from '../../lib/format.js'
import { impactOf } from './model.js'
import { decided } from '../../../ide/plan.js'

/** Totals of one consumer's plans: each is a summary, or `{ file, summary }` or `{ file, error }`. */
export function totals(plans) {
  const out = { nodes: 0, recompute: 0, rows: 0, dynamic: 0, worker_s: 0, errors: [] }
  for (const p of plans || []) {
    const summary = p.summary ?? (p.nodes ? p : null)
    if (!summary) { out.errors.push([p.file, p.error ?? 'no plan'].filter(Boolean).join(': ')); continue }
    const nodes = summary.nodes.filter(n => !n.pruned).map(decided)
    out.nodes += nodes.length
    out.recompute += nodes.filter(n => n.state !== 'Cached').length
    for (const stage of summary.stages) {
      if (stage.volume.Exact) out.rows += stage.volume.Exact.rows_upper_bound
      else out.dynamic += 1
    }
    out.worker_s += summary.est_worker_s ?? 0
  }
  return out
}

/** Run Impact for `upstream` into `el`. */
export async function showImpact(el, upstream) {
  mount(el, loading(`Planning the consumers of ${upstream} against its checkout…`))
  let answer
  try {
    answer = await impactOf(upstream)
  } catch (error) {
    return mount(el, failure(error, () => showImpact(el, upstream)))
  }
  if (!answer.projects.length) return mount(el, h('p.faint', 'No consumers'))
  const rows = answer.projects.sort((a, b) => a.project.localeCompare(b.project)).map(item => {
    if (item.error) return h('tr', h('td', item.project), h('td.faint', { colSpan: 4 }, item.error))
    const t = totals(item.plans)
    const verdict = t.errors.length ? h('span.bad', { title: t.errors.join('\n') }, `${t.errors.length} file${t.errors.length === 1 ? '' : 's'} would fail`)
      : t.recompute ? `${count(t.recompute)} of ${count(t.nodes)} operations` : 'nothing (all cached)'
    return h('tr',
      h('td', item.project, h('span.faint', item.aliases?.length ? ' @' + item.aliases.join(', @') : '')),
      h('td', verdict),
      h('td.num', t.rows ? '≤ ' + compact(t.rows) + ' rows' : '', t.dynamic ? h('span.faint', ` +${t.dynamic} dynamic`) : ''),
      h('td.num', t.worker_s ? `~${t.worker_s.toFixed(1)} worker-s` : ''))
  })
  mount(el,
    h('table.dep-impact', h('thead', h('tr', h('th', 'Consumer'), h('th', 'Would recompute'), h('th', 'Rows'), h('th', 'Estimate'))),
      h('tbody', rows)))
}
