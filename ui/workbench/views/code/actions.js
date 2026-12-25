// Run actions of a table hover card. They work at any commit: at the branch
// head a run publishes to that branch (`tl run --branch B`); at an earlier
// commit it runs that commit's recorded source seeded by it and publishes to
// a branch the user names (`tl run --from C --branch D`). Try, at the head
// only, recomputes the first N rows with the checkout's code into a fresh
// `try/<branch>` seeded by the head (`tl run --try N`), so the branch itself
// is never touched. The owner decides and revalidates everything; nothing
// here plans.
import { h } from '../../lib/h.js'
import { state } from '../../lib/store.js'
import { startRun } from '../../host.js'
import { short } from '../../lib/format.js'
import { toast } from '../../shell/toast.js'

async function launch(body, label, to = body.to) {
  try {
    toast(`${label} started (${short(await startRun(body))})${to ? `, publishes to ${to}` : ''}`)
  } catch (e) { toast(e.message, 'error') }
}

/**
 * Run (and Keep, when the planner found the operation's earlier cached
 * output) for one table card. At an earlier commit a click first asks for
 * the branch to publish to, inline.
 */
export function runActions(card, node) {
  const data = state.data
  const atHead = data.commit === data.head
  const target = card.key
  const start = (button, body, label) => {
    if (atHead) return launch(body, label)
    const name = h('input.lens-name', { value: `${state.branch}-${String(data.commit).slice(0, 8)}`, 'aria-label': 'Branch to publish to' })
    const go = () => name.value.trim() && launch({ ...body, to: name.value.trim() }, label)
    name.addEventListener('keydown', e => { if (e.key === 'Enter') go(); if (e.key === 'Escape') form.replaceWith(button) })
    const form = h('span.lens-form', 'into branch', name, h('button.lens-link', { onClick: go }, label))
    button.replaceWith(form)
    name.select()
  }
  // An earlier commit's run is seeded by what that commit stored, not by the
  // head that Plan on the commit compares against.
  const at = String(data.commit).slice(0, 8)
  // At the head a run always runs the checkout, which is Local changes while it differs.
  const where = atHead ? `on ${state.branch}${state.local ? ' with Local changes (the checkout)' : ''}`
    : `with the code of ${at}, seeded by what ${at} stored, into a new branch`
  const run = h('button.lens-link', { title: `Run ${target} ${where}` }, 'Run')
  run.onclick = () => start(run, { target }, 'Run')
  // Keep reruns the table reusing the output an earlier version of the
  // operation stored, instead of recomputing it with the changed code; it
  // only applies where the plan recomputes because that code changed.
  const changed = node?.plan?.reasons?.includes('OpCodeChanged')
  const keep = node?.keep && changed && h('button.lens-link', {
    title: `Run ${target} ${where}, reusing what ${node.keep} stored before its code changed` }, 'Keep old results')
  if (keep) keep.onclick = () => start(keep, { target, keep: node.keep }, 'Keep')
  return [run, atHead && tryAction(node?.slice_target ?? target), keep]
}

/**
 * Try: ask inline for the row count, then start the try run. A column
 * producer is sliced through `table.column` (program.js `slice_target`).
 */
function tryAction(target) {
  const to = `try/${state.branch}`
  const button = h('button.lens-link', { title: `Recompute the first rows of ${target} into ${to}, replacing its previous try` }, 'Try')
  button.onclick = () => {
    const rows = h('input.lens-name', { type: 'number', min: 1, step: 1, value: 50, 'aria-label': 'Rows to try' })
    const go = () => {
      const n = Number(rows.value)
      if (Number.isInteger(n) && n > 0) launch({ target, rows: n }, 'Try', to)
      else toast('Try needs a positive whole number of rows', 'error')
    }
    rows.addEventListener('keydown', e => { if (e.key === 'Enter') go(); if (e.key === 'Escape') form.replaceWith(button) })
    const form = h('span.lens-form', 'first', rows, 'rows', h('button.lens-link', { onClick: go }, 'Try'))
    button.replaceWith(form)
    rows.select()
  }
  return button
}
