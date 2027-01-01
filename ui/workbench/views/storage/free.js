// The two ways to free space, each confirmed against what it will take: a
// cleanup under the rule, and deleting one table's stored data.
import { h, icon, mount } from '../../lib/h.js'
import { state } from '../../lib/store.js'
import { db } from '../../host.js'
import { bytes, count, short, tableName } from '../../lib/format.js'
import { dialog } from '../../shell/dialog.js'
import { toast } from '../../shell/toast.js'
import { keeperName, label } from './tables.js'
import { modeOf, ruleText, tally, usd } from './rule.js'

/** `null` when a rebuild cost is unknown for some of it. */
const cost = list => list.some(v => v.rebuild_usd == null) ? null : list.reduce((n, v) => n + v.rebuild_usd, 0)

/** A dry run that a cleanup can be held to. */
async function preview(request) {
  const plan = await db().storage.collect({ dryRun: true, ...request })
  if (plan.stamp == null) throw Error('The server did not report the state of the store, so space cannot be freed safely')
  return plan
}

/** Facts as [label, value], without those that are off. */
const facts = (...list) => h('div.sto-facts', list.filter(Boolean).map(([label, value]) => [h('span.faint', label), h('span', value)]))

/** What the rule takes and, if asked, compaction and old cache entries too. The size, the outputs and the stamp that
 *  the cleanup must match are all of one dry run: the page may have been read before the store changed. */
export async function confirmCleanup(ctx) {
  const all = h('input', { type: 'checkbox' })
  let policy, first
  const look = async mode => cleanup(policy, mode, await preview({ policy, mode, candidates: true }))
  try {
    policy = await db().storage.policy()
    first = await look(modeOf(policy))
  } catch (e) { return toast(e.message, 'error') }
  const { show, status, busy } = confirm({ title: 'Free up space', ctx, policy, option: h('label.sto-option', all, 'Also compact packs and expire old unit cache') }, first)
  let turn = 0, shown = false
  all.onchange = async () => {
    const mine = ++turn, full = all.checked
    busy(true)
    mount(status, 'Checking')
    try {
      const next = await look(full ? 'full' : modeOf(policy))
      if (mine !== turn) return
      shown = full
      show(next)
    } catch (e) {
      if (mine !== turn) return
      // What is on screen still holds.
      all.checked = shown
      busy(false)
      mount(status, h('span.bad', e.message))
    }
  }
}

/** What a dry run of a cleanup found, as the dialog shows it. */
function cleanup(policy, mode, plan) {
  const taken = plan.candidates.filter(c => c.selected), full = mode === 'full'
  const { selected, evicted_commits: evicted, evicted_bytes, compacted_packs: packs, expired_failures: failures } = plan
  return {
    verb: plan.reclaimable_bytes > 0 ? `Free up ${bytes(plan.reclaimable_bytes)}` : full ? 'Compact & clean up' : failures > 0 ? 'Remove failed runs' : 'Clean up',
    content: [
      facts(['Rule', ruleText(policy) ?? 'none (unused files only)'],
        selected > 0 && ['Files to delete', count(selected)],
        evicted > 0 && ['Evicted history', tally([evicted, 'version']) + (evicted_bytes != null ? ` (${bytes(evicted_bytes)})` : '')],
        packs > 0 && ['Compacted packs', count(packs)],
        failures > 0 && ['Failed runs', count(failures)]),
      taken.length > 0 && list(['Output', 'Made by', 'Size', 'Rebuild cost'], taken.map(c => [tableName(c.port) || 'rows', h('code', { title: c.execution }, short(c.execution)), bytes(c.bytes), usd(c.rebuild_usd)])),
    ],
    request: { mode, stamp: plan.stamp },
  }
}

/** Delete what the current branch stores for one table. The owner decides
 *  what that takes, so the size and any other holder come from its dry run. */
export async function confirmDelete(ctx, t) {
  let plan
  try { plan = await preview({ drop: t.name }) } catch (e) { return toast(e.message, 'error') }
  const current = t.versions.filter(v => v.current)
  const others = [...new Set(current.flatMap(v => v.keep).filter(k => k.name !== state.branch).map(k => k.kind === 'pin' ? 'a pin' : keeperName(k)))]
  if (plan.protected) {
    dialog(`Delete ${label(t)}`, h('div.sto-confirm', facts(['Still kept by', others.join(', ') || 'an active run'])))
    return
  }
  confirm({ title: `Delete stored data of ${label(t)}`, ctx, danger: true }, {
    verb: `Delete ${bytes(plan.reclaimable_bytes)}`,
    content: facts(['Frees', bytes(plan.reclaimable_bytes)],
      ['Version', `the one on ${state.branch}, ${count(current[0]?.rows ?? 0)} rows`],
      ['Rebuild cost', usd(cost(current))]),
    request: { drop: t.name, stamp: plan.stamp },
  })
}

const list = (head, rows) => h('div.sto-list', h('table.sto-grid',
  h('thead', h('tr', head.map((c, i) => h('th', { class: i ? 'num' : '' }, c)))),
  h('tbody', rows.map(r => h('tr', r.map((c, i) => h('td', { class: i ? 'num' : '' }, c)))))))

/** A dialog that does what it shows. `option` changes what that is, through what this returns. */
function confirm({ title, ctx, policy = null, danger = false, option = null }, first) {
  const go = h('button.btn', { class: danger ? 'danger' : 'primary' }), status = h('span.faint'), content = h('div.sto-plan')
  let request
  const busy = on => { go.disabled = on }
  const show = next => {
    request = next.request
    mount(content, next.content)
    mount(go, icon('trash'), next.verb)
    mount(status)
    busy(false)
  }
  show(first)
  const d = dialog(title, h('div.sto-confirm', content, option,
    h('div.sto-actions', status, h('span.grow'), go)))
  const lock = on => { busy(on); const box = option?.querySelector('input'); if (box) box.disabled = on }
  go.onclick = async () => {
    lock(true)
    mount(status, 'Freeing space')
    try {
      // The stamp does not cover the rule, and only a dry run may name one: a cleanup runs under the server's own.
      if (policy && JSON.stringify(await db().storage.policy()) !== JSON.stringify(policy))
        throw Error('The cleanup rule has changed. Close this dialog and try again')
      const r = await db().storage.collect(request)
      d.close()
      // A drop only withdraws the table: its files go with a later cleanup.
      toast(request.drop ? `Deleted. A cleanup can now free ${bytes(r.reclaimable_bytes)}`
        : !r.deleted_bytes && r.compacted_packs > 0 ? `Compacted ${tally([r.compacted_packs, 'pack'])}` : `Freed ${bytes(r.deleted_bytes)}`)
      ctx.reload()
    } catch (e) { mount(status, h('span.bad', e.message)); lock(false) }
  }
  return { show, status, busy }
}
