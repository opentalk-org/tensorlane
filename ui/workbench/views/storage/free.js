// The two ways to free space, each confirmed against what it will take: a
// cleanup under the rule, and deleting one table's stored data.
import { h, icon, mount } from '../../lib/h.js'
import { state } from '../../lib/store.js'
import { db } from '../../host.js'
import { bytes, count, short, tableName } from '../../lib/format.js'
import { dialog } from '../../shell/dialog.js'
import { toast } from '../../shell/toast.js'
import { keeperName, label } from './tables.js'
import { ruleText, usd } from './rule.js'

/** `null` when a rebuild cost is unknown for some of it. */
const cost = list => list.some(v => v.rebuild_usd == null) ? null : list.reduce((n, v) => n + v.rebuild_usd, 0)

/** A dry run that a cleanup can be held to, or null once the reader knows why there is none. */
async function preview(request) {
  try {
    const plan = await db().storage.collect({ dryRun: true, ...request })
    if (plan.stamp == null) throw Error('The server did not say which state of the store it looked at, so nothing can be freed safely')
    return plan
  } catch (e) { toast(e.message, 'error'); return null }
}

/** What the rule takes. The size, the outputs and the stamp that the cleanup must match are all of one dry run:
 *  the page may have been read before the store changed. */
export async function confirmCleanup(ctx) {
  let policy
  try { policy = await db().storage.policy() } catch (e) { return toast(e.message, 'error') }
  const plan = await preview({ policy, candidates: true })
  if (!plan) return
  const taken = plan.candidates.filter(c => c.selected), size = bytes(plan.reclaimable_bytes)
  confirm({
    title: `Free up ${size}`, verb: `Free up ${size}`, ctx,
    content: [
      h('div.sto-facts', h('span.faint', 'Rule'), h('span', ruleText(policy) ?? 'none'), plan.expired_failures > 0 && [h('span.faint', 'Failed runs'), h('span', count(plan.expired_failures))]),
      taken.length > 0 && list(['Output', 'Made by', 'Size', 'Rebuild cost'], taken.map(c => [tableName(c.port) || 'rows', h('code', { title: c.execution }, short(c.execution)), bytes(c.bytes), usd(c.rebuild_usd)])),
    ],
    request: { stamp: plan.stamp }, policy,
  })
}

/** Delete what the current branch stores for one table. The owner decides
 *  what that takes, so the size and any other holder come from its dry run. */
export async function confirmDelete(ctx, t) {
  const plan = await preview({ drop: t.name })
  if (!plan) return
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

function confirm({ title, verb, content, request, ctx, policy = null, danger = false }) {
  const go = h('button.btn', { class: danger ? 'danger' : 'primary' }, icon('trash'), verb)
  const status = h('span.faint')
  const d = dialog(title, h('div.sto-confirm', content,
    h('div.sto-actions', status, h('span.grow'), go)))
  go.onclick = async () => {
    go.disabled = true
    mount(status, 'Freeing space')
    try {
      // The stamp does not cover the rule, and only a dry run may name one: a cleanup runs under the server's own.
      if (policy && JSON.stringify(await db().storage.policy()) !== JSON.stringify(policy))
        throw Error('The cleanup rule changed since this was shown. Close this and look again')
      const r = await db().storage.collect(request)
      d.close()
      // A drop only withdraws the table: its files go with a later cleanup.
      toast(request.drop ? `Deleted. A cleanup can now free ${bytes(r.reclaimable_bytes)}` : `Freed ${bytes(r.deleted_bytes)}`)
      ctx.reload()
    } catch (e) { mount(status, h('span.bad', e.message)); go.disabled = false }
  }
}
