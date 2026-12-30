// Run actions of a table hover card. Run and Try open the Run Plan (views/changes/plan.js), which shows what they
// compute and starts them. Keep starts at once: at the branch head on that branch, at an earlier commit with its
// recorded source and data into a branch the user names (`tl run --from C --branch D`). The owner decides and
// revalidates everything; nothing here plans.
import { h, icon } from '../../lib/h.js'
import { state } from '../../lib/store.js'
import { atHead, startRun } from '../../launch.js'
import { short } from '../../lib/format.js'
import { canRun, tryBlocker } from '../../shell/runactions.js'
import { toast } from '../../shell/toast.js'
import { openRunPlan } from '../changes/plan.js'

async function keepResults(body) {
  if (!canRun()) return   // the card can outlive the answer that allowed it
  try {
    toast(`Keep started (${short(await startRun(body))})${body.to ? `, publishes to ${body.to}` : ''}`)
  } catch (e) { toast(e.message, 'error') }
}

/** Run, Try (at the head, once it has results) and, when the planner found the operation's earlier cached output, Keep for one table
    card. Nothing for a token that may not run. */
export function runActions(card, node) {
  if (!canRun()) return []
  const data = state.data, target = card.key, here = atHead(data)
  const run = h('button.lens-link', { title: `See what running ${target} would compute, then run it`, onClick: () => openRunPlan(target) }, icon('play'), 'Run')
  // A column's producer is tried through `table.column` (program.js `slice_target`).
  const tried = node?.slice_target ?? target
  const attempt = !tryBlocker(tried, data) && h('button.lens-link', { title: `Recompute the first rows of ${tried} into try/${state.branch}, replacing its previous try`,
    onClick: () => openRunPlan(tried, { mode: 'try' }) }, icon('flask'), 'Try')
  return [run, attempt, keepAction(target, node, data, here)]
}

/**
 * Keep reruns the table reusing the output an earlier version of the operation stored, instead of recomputing it with
 * the changed code; it only applies where the plan recomputes because that code changed.
 */
function keepAction(target, node, data, here) {
  if (!node?.keep || !node.plan?.reasons?.includes('OpCodeChanged')) return null
  // An earlier commit's run is seeded by what that commit stored, not by the head that Plan on the commit compares against.
  const at = short(data.commit)
  // At the head a run always runs the checkout, which is Local changes while it differs.
  const where = here ? `on ${state.branch}${state.local ? ' with Local changes (the checkout)' : ''}`
    : `with the code of ${at}, seeded by what ${at} stored, into a new branch`
  const button = h('button.lens-link', { title: `Run ${target} ${where}, reusing what ${node.keep} stored before its code changed` }, icon('keep'), 'Keep old results')
  button.onclick = () => {
    if (here) return keepResults({ target, keep: node.keep })
    const name = h('input.lens-name', { value: `${state.branch}-${at}`, 'aria-label': 'Branch to publish to' })
    const go = () => name.value.trim() && keepResults({ target, keep: node.keep, to: name.value.trim() })
    name.addEventListener('keydown', e => { if (e.key === 'Enter') go(); if (e.key === 'Escape') form.replaceWith(button) })
    const form = h('span.lens-form', 'into branch', name, h('button.lens-link', { onClick: go }, 'Keep'))
    button.replaceWith(form)
    name.select()
  }
  return button
}
