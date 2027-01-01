// The cleanup rule: in words, and its form. The form edits the store's GC
// policy (`tl gc --config set`) in days and GiB and shows what the rule would
// free before it is saved. Fields it does not show keep their stored value.
import { h, icon, mount } from '../../lib/h.js'
import { db } from '../../host.js'
import { bytes, count } from '../../lib/format.js'
import { dialog } from '../../shell/dialog.js'
import { toast } from '../../shell/toast.js'

const DAY = 86400, GIB = 2 ** 30
export const usd = n => n == null ? '-' : n === 0 ? '$0' : n < 0.01 ? '< $0.01' : '$' + n.toFixed(2)
export const priced = policy => policy.gc_pricing?.storage_usd_per_gb_day != null
const plural = (n, unit) => `${+n.toFixed(1)} ${unit}${+n.toFixed(1) === 1 ? '' : 's'}`
/** "3 files, 1 version" of [count, word], without what there is none of. */
export const tally = (...list) => list.filter(([n]) => n > 0).map(([n, what]) => `${count(n)} ${what}${n === 1 ? '' : 's'}`).join(', ')
/** A span of seconds: "7 days", "5 hours", "12 minutes". */
export const until = s => s >= DAY ? plural(s / DAY, 'day') : s >= 3600 ? plural(Math.round(s / 3600), 'hour') : plural(Math.max(1, Math.round(s / 60)), 'minute')

/** How much a cleanup under this policy does: without a rule only unused files and failed runs go. */
export const modeOf = policy => policy.mode === 'manual' ? 'manual' : 'auto'

/** The rule in words, or null without one. */
export function ruleText(p) {
  if (p.mode === 'ttl') return `versions older than ${until(p.ttl)}`
  if (p.mode === 'budget') return `keep the store under ${bytes(p.max_storage)}`
  if (p.mode === 'break_even') return `rebuild costs less than storing for ${plural(p.min_break_even, 'day')}`
  return p.keep_failed != null ? 'failed runs only' : null
}

const MODES = [['ttl', 'By age'], ['budget', 'By size limit'], ['break_even', 'By cost'], ['manual', 'Off']]
/** Fields as [label, unit, read, write]; an empty optional one is left out of the policy. */
const field = (label, unit, key, scale = 1, optional = '') => ({ label, unit, optional,
  read: p => p[key] == null ? '' : +(p[key] / scale).toFixed(3),
  write: (p, v) => { if (v == null) delete p[key]; else p[key] = scale === 1 ? v : Math.round(v * scale) } })
const price = (label, unit, key, optional = '') => ({ label, unit, optional,
  read: p => p.gc_pricing?.[key] ?? '',
  write: (p, v) => { p.gc_pricing = { ...p.gc_pricing }; if (v == null) delete p.gc_pricing[key]; else p.gc_pricing[key] = v
    if (!Object.keys(p.gc_pricing).length) delete p.gc_pricing } })
const SHOWN = {
  ttl: [field('Older than', 'days', 'ttl', DAY)],
  budget: [field('Keep under', 'GiB', 'max_storage', GIB)],
  break_even: [field('Rebuild costs less than storing for', 'days', 'min_break_even')],
  manual: [],
}
const START = { ttl: { ttl: 7 * DAY }, budget: { max_storage: 50 * GIB, min_break_even: 0 }, break_even: { min_break_even: 30 }, manual: {} }
const PRICES = [price('Storage', '$ per GB and day', 'storage_usd_per_gb_day'), price('Worker', '$ per second', 'worker_usd_per_s')]
const ADVANCED = [
  field('Keep all history for', 'days', 'keep_history', DAY, 'off'),
  field('Keep unused branches for', 'days', 'keep_branch_tips', DAY, 'always'),
  field('Wait before freeing', 'hours', 'orphan_grace_s', 3600, '1'),
]

export function editRule(ctx) {
  const { answer } = ctx
  const draft = structuredClone(answer.policy)
  if (draft.mode === 'manual' && draft.keep_failed == null) { Object.assign(draft, { mode: 'ttl', ...START.ttl }, answer.auto ? { auto: true } : {}) }
  const form = h('div.sto-form'), result = h('div.sto-result'), save = h('button.btn.primary', icon('check'), 'Save rule')
  let timer, turn = 0

  // One dry run after typing stops: it walks the whole history.
  const changed = () => {
    clearTimeout(timer)
    // An answer on its way is about an earlier draft.
    const mine = ++turn
    mount(result, h('span.faint', 'Checking'))
    save.disabled = true
    timer = setTimeout(async () => {
      try {
        const r = await db().storage.collect({ dryRun: true, policy: draft, mode: modeOf(draft) })
        if (mine !== turn) return
        const parts = tally([r.evicted_commits, 'version'], [r.selected, 'file'], [r.expired_failures, 'failed run'])
        mount(result, 'Would free ', h('b', bytes(r.reclaimable_bytes ?? r.selected_bytes)), parts && h('span.faint', parts))
        save.disabled = false
      } catch (e) { if (mine === turn) mount(result, h('span.bad', e.message)) }
    }, 400)
  }
  const input = f => h('label.sto-field', h('span', f.label),
    h('input.field', { inputMode: 'decimal', value: f.read(draft), placeholder: f.optional, onInput: e => {
      const text = e.currentTarget.value.trim(), v = Number(text)
      f.write(draft, text === '' || !Number.isFinite(v) ? null : v)
      changed()
    } }), h('span.faint', f.unit))

  function paint() {
    const costs = draft.mode === 'budget' || draft.mode === 'break_even'
    mount(form,
      h('label.sto-field', h('span', 'Free old versions'), h('select.field', { onChange: e => {
        const mode = e.currentTarget.value
        for (const k of ['ttl', 'max_storage', 'min_break_even']) delete draft[k]
        Object.assign(draft, { mode }, START[mode]); paint()
      } }, MODES.map(([mode, name]) => h('option', { value: mode, selected: draft.mode === mode }, name))), h('span')),
      SHOWN[draft.mode].map(input),
      costs && PRICES.map(input),
      h('label.sto-field', h('span', 'Also keep branches'), h('input.field', { value: (draft.protect_branches ?? []).join(', '), placeholder: 'none',
        onInput: e => { draft.protect_branches = e.currentTarget.value.split(',').map(s => s.trim()).filter(Boolean); changed() } }), h('span')),
      input(field('Remove failed runs after', 'days', 'keep_failed', DAY, 'never')),
      // Only where the server can run it by itself.
      answer.can_delete && answer.auto != null && h('label.sto-field', h('span', 'Run'), h('select.field', { onChange: e => { draft.auto = e.currentTarget.value === 'daily' } },
        h('option', { value: 'daily', selected: !!draft.auto }, 'Every day'), h('option', { value: 'hand', selected: !draft.auto }, 'Only when started here')), h('span')),
      h('details', h('summary', 'Advanced'), ADVANCED.map(input)))
    changed()
  }
  const d = dialog('Cleanup rule', h('div.sto-confirm', form,
    h('div.sto-actions', result, h('span.grow'), save)))
  d.el.addEventListener('close', () => { clearTimeout(timer); turn++ })
  save.onclick = async () => {
    save.disabled = true
    try { await db().storage.setPolicy(draft); d.close(); toast('Rule saved'); ctx.reload() }
    catch (e) { mount(result, h('span.bad', e.message)); save.disabled = false }
  }
  paint()
}
