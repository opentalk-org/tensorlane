// The two ways to free space, each confirmed against what it will take: a
// cleanup under the rule, and deleting one table's stored data.
import { h, icon, mount } from '../../lib/h.js'
import { state } from '../../lib/store.js'
import { db } from '../../host.js'
import { bytes, count } from '../../lib/format.js'
import { dialog } from '../../shell/dialog.js'
import { toast } from '../../shell/toast.js'
import { keeperName, label } from './tables.js'
import { ruleText, usd } from './rule.js'

/** `null` when a rebuild cost is unknown for some of it. */
const cost = list => list.some(v => v.rebuild_usd == null) ? null : list.reduce((n, v) => n + v.rebuild_usd, 0)

/** What the rule takes, by table. It runs only on the catalog this shows. */
export function confirmCleanup(ctx) {
  const { free, policy, tables } = ctx.answer
  const taken = tables.map(t => [t, t.versions.filter(v => v.free_bytes)]).filter(([, list]) => list.length)
  confirm({
    title: `Free up ${bytes(free.bytes)}`, verb: `Free up ${bytes(free.bytes)}`, ctx,
    content: [
      h('div.sto-facts', h('span.faint', 'Rule'), h('span', ruleText(policy)), free.failed_runs > 0 && [h('span.faint', 'Failed runs'), h('span', count(free.failed_runs))]),
      list(['Table', 'Versions', 'Size', 'Rebuild cost'], taken.map(([t, v]) => [label(t), count(v.length), bytes(t.free_bytes), usd(cost(v))])),
    ],
    request: { stamp: free.stamp },
  })
}

/** Delete what the current branch stores for one table. The owner decides
 *  what that takes, so the size and any other holder come from its dry run. */
export async function confirmDelete(ctx, t) {
  let plan
  try { plan = await db().storage.collect({ dryRun: true, drop: t.name }) } catch (e) { return toast(e.message, 'error') }
  const current = t.versions.filter(v => v.current)
  const others = [...new Set(current.flatMap(v => v.keep).filter(k => k.name !== state.branch).map(k => k.kind === 'pin' ? 'a pin' : keeperName(k)))]
  if (plan.protected) {
    dialog(`Delete ${label(t)}`, h('div.sto-confirm', h('div.sto-facts', h('span.faint', 'Still kept by'), h('span', others.join(', ') || 'an active run'))))
    return
  }
  confirm({
    title: `Delete stored data of ${label(t)}`, verb: `Delete ${bytes(plan.reclaimable_bytes)}`, ctx,
    content: h('div.sto-facts',
      h('span.faint', 'Frees'), h('span', bytes(plan.reclaimable_bytes)),
      h('span.faint', 'Version'), h('span', `the one on ${state.branch}, ${count(current[0]?.rows ?? 0)} rows`),
      h('span.faint', 'Rebuild cost'), h('span', usd(cost(current)))),
    request: { drop: t.name, stamp: plan.stamp }, danger: true,
  })
}

const list = (head, rows) => h('div.sto-list', h('table.sto-grid',
  h('thead', h('tr', head.map((c, i) => h('th', { class: i ? 'num' : '' }, c)))),
  h('tbody', rows.map(r => h('tr', r.map((c, i) => h('td', { class: i ? 'num' : '' }, c)))))))

function confirm({ title, verb, content, request, ctx, danger = false }) {
  const go = h('button.btn', { class: danger ? 'danger' : 'primary' }, icon('trash'), verb)
  const status = h('span.faint')
  const d = dialog(title, h('div.sto-confirm', content,
    h('div.sto-actions', status, h('span.grow'), go)))
  go.onclick = async () => {
    go.disabled = true
    mount(status, 'Freeing space')
    try {
      const r = await db().storage.collect(request)
      d.close()
      toast(`Freed ${bytes(r.reclaimable_bytes)}`)
      ctx.reload()
    } catch (e) { mount(status, h('span.bad', e.message)); go.disabled = false }
  }
}
