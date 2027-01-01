// Storage: what the store holds, what can be freed and why the rest stays.
// One screen: the action, the cleanup rule, every table under one total, and
// past cleanups, all in the same columns. Everything comes from owner routes,
// the same operations `tl gc` runs; this page decides nothing.
import { h, icon, mount, loading, failure } from '../../lib/h.js'
import { state } from '../../lib/store.js'
import { scope, isAbort } from '../../lib/life.js'
import { db, load } from '../../host.js'
import { ago, bytes, count, tableName, when } from '../../lib/format.js'
import { grid, openGroups, tablesView, unfold } from './tables.js'
import { confirmCleanup } from './free.js'
import { editRule, priced, ruleText, tally, usd, until } from './rule.js'
import { codeOnlyBanner } from './evicted.js'
import { describes } from '../../lib/screen.js'

const open = new Set()   // tables whose versions are shown

export function render(_tab, root) {
  const sc = scope()
  const body = h('div.sto')
  const bar = h('div.viewbar')
  mount(root, bar, body)
  let painted = null, last = null, shown = null // the branch on screen, and its commit
  let reading = true

  function draw() {
    const ctx = { answer: last, open, reload: () => { load(); paint() } }
    mount(bar, actions(ctx))
    // The row in focus is made anew.
    const at = document.activeElement, rowKey = at instanceof HTMLElement && body.contains(at) ? at.dataset.row : undefined
    mount(body, rule(ctx), codeOnlyBanner(), tablesView(ctx), history(last.collections))
    if (rowKey != null) rowOf(rowKey)?.focus({ preventScroll: true })
  }
  const rowOf = key => [...body.querySelectorAll('tr')].find(tr => tr.dataset.row === key)
  /** Open the row of a table, or of the unused data, and bring it into view. */
  function show(name) {
    const key = unfold(name, last, open)
    draw()
    const row = rowOf(key)
    row?.focus({ preventScroll: true })
    row?.scrollIntoView({ block: 'center' })
  }

  const paint = sc.latest(async ({ signal, active }) => {
    if (!state.data || state.view !== 'storage') return
    if (painted !== state.branch) mount(body, loading())
    painted = state.branch
    shown = state.data.head
    reading = true
    try {
      const answer = await db().storage.usage()
      if (!active()) return
      last = answer
      draw()
    } catch (e) { if (!isAbort(e) && active()) mount(body, failure(e, paint)) }
    if (active()) reading = false
  })
  sc.add(describes('storage', { describe: () => ({ rule: last && (ruleText(last.policy) ?? 'none'), stored_bytes: last?.stored, can_free_bytes: last?.free?.bytes,
    open_tables: [...open], open_groups: openGroups(), past_cleanups: last?.collections.length, loading: reading }), open: show }))
  // Coming back or a new commit reads again; other updates leave an open
  // confirmation alone.
  sc.on(['view'], paint)
  sc.on(['data'], () => { if (state.branch !== painted || state.data?.head !== shown) paint() })
  paint()
  return sc.dispose
}

const fact = (label, ...value) => h('span.fleet-fact', h('span.faint', label), ...value)

/** Free up, or what stands in its way, and the rule behind it. */
function actions(ctx) {
  const { policy, free, can_delete } = ctx.answer
  const none = policy.mode === 'manual' && policy.keep_failed == null
  // Files that nothing refers to can go without a rule too.
  const some = free?.bytes > 0 || free?.failed_runs > 0
  const idle = none && free && !some && state.data.can_collect && can_delete
  return [!idle && freeUp(ctx), state.data.can_manage && h('button.btn', { class: none && !some ? 'primary' : 'outline', onClick: () => editRule(ctx) }, icon('history'), none ? 'Set a cleanup rule' : 'Cleanup rule')]
}

function freeUp(ctx) {
  const { can_delete, free } = ctx.answer
  if (!state.data.can_collect || !can_delete) return h('span.sto-note', icon('lock'), 'No permission to free space')
  if (!free) return h('span.sto-note', h('i.dot.running'), 'A run is active')
  const nothing = !free.bytes && !free.failed_runs
  return h('button.btn', { class: nothing ? 'outline' : 'primary', disabled: nothing, onClick: () => confirmCleanup(ctx) }, icon('trash'),
    nothing ? 'Nothing to free' : free.bytes ? `Free up ${bytes(free.bytes)}` : 'Remove failed runs')
}

/** The rule in words, what it never touches, and when it runs, on a server that runs it by itself. */
function rule(ctx) {
  const { policy, auto, can_delete, stored, free } = ctx.answer
  const kept = ['branch heads', 'pins', 'tags', ...(policy.protect_branches ?? []), ...(policy.protect_tags ?? []).map(t => 'tag ' + t)]
  const text = ruleText(policy)
  const cost = priced(policy) ? stored / 1e9 * policy.gc_pricing.storage_usd_per_gb_day * 30 : null
  return h('div.fleet-strip',
    fact('Rule', h('span', { class: text ? '' : 'faint' }, text ?? 'none')),
    fact('Always keeps', h('span', kept.join(', '))),
    (policy.keep_failed != null || free?.failed_runs > 0) && fact('Failed runs', policy.keep_failed != null && h('span', `kept ${until(policy.keep_failed)}`), free?.failed_runs > 0 && h('span.sto-free', `${count(free.failed_runs)} expired`)),
    // Some servers say only that it is on.
    can_delete && text && auto && fact('Runs', h('span', auto.next_at && { title: when(auto.next_at) }, 'every day', auto.next_at && (auto.next_at * 1000 > Date.now() ? `, next in ${until(auto.next_at - Date.now() / 1000)}` : ', due now')),
      auto.error && h('span.bad', { title: auto.error }, icon('alert'), 'last try failed')),
    // A very large store lists a part of its versions.
    ctx.answer.truncated && h('span.warn', icon('alert'), 'Not all versions listed'),
    cost != null && fact('Cost', h('span', usd(cost), ' per month')))
}

const KINDS = { manual: 'Cleanup', auto: 'Rule cleanup', compact: 'Compaction', full: 'Full cleanup',
  // Older servers name the rule.
  ttl: 'Rule, by age', budget: 'Rule, by size limit', break_even: 'Rule, by cost' }

/** What a cleanup removed. A deleted table is only withdrawn, so it says what a cleanup could free from then on. */
const freed = c => c.target && !c.deleted_bytes && c.reclaimable_bytes
  ? h('td.num.faint', { title: 'Withdrawn. A cleanup frees it' }, `${bytes(c.reclaimable_bytes)} can go`) : h('td.num', bytes(c.deleted_bytes))

/** Past cleanups, newest first (the owner keeps the last 64), in the columns
 *  of the tables above: what was freed stands under what can be. */
function history(log) {
  if (!log.length) return null
  return grid(['Past cleanups', '', 'Freed', 'Versions', 'Failed runs', 'Started by', 'When', ''], log.map(c => h('tr',
    h('td', c.target ? `Deleted ${tableName(c.target)}` : KINDS[c.mode] ?? 'Cleanup',
      c.compacted_packs > 0 && h('span.faint', ` (${tally([c.compacted_packs, 'pack'])} compacted)`), c.error && h('span.warn', { title: c.error }, ' (stopped early)')),
    h('td'), freed(c), h('td.num', { title: tally([c.deleted_objects, 'file'], [c.compacted_packs, 'compacted pack']) || null }, count(c.selected)), h('td.num', count(c.expired_failures)),
    h('td', c.principal), h('td', { title: when(c.at) }, ago(c.at)), h('td'))))
}
