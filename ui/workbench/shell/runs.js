// Starting runs, and the note beside the tabs: a way to see and run
// Local changes (the cost is the tooltip), or how far the active run is. What
// Pipeline shows follows from the revision picked in the top bar or History (see `load` in ../host.js).
// A plan of Local changes follows edits on disk while Auto-refresh is on;
// regaining focus checks at once, or re-plans once while paused.
import { h, mount, icon } from '../lib/h.js'
import { state, set, on, layout } from '../lib/store.js'
import { load, runStatus, follow, show, cancelRun, startRun, startContinuousRun, stopContinuousRun } from '../host.js'
import { dialog } from './dialog.js'
import { toast } from './toast.js'
import { short } from '../lib/format.js'
import { planTotals } from '../modes.js'
import { localChanges } from '../views/changes/page.js'

// The owner starts runs from a commit, so the first one comes from the command line.
const FIRST = 'Start the first run in a terminal: tl run <file>:<table>'
const clip = text => text.length > 80 ? text.slice(0, 79) + '…' : text
const seconds = s => s >= 90 ? `${Math.round(s / 60)} min` : `${Math.round(s)} s`

/** History's controls: start a run, once or continuously. */
export function runControls() {
  const root = h('div.run-controls')
  function render() {
    const d = state.data, cont = state.continuous
    mount(root,
      h('button.btn.primary', { disabled: !d?.head, title: d && !d.head ? FIRST : 'Run a table', onClick: () => openRunDialog(d) }, icon('play'), 'Run'),
      cont ? h('button.btn.outline', { title: `Running continuously: ${cont.target}, debounce ${cont.debounce_ms} ms`,
        onClick: async () => {
          try { await stopContinuousRun(); toast('Continuous runner stopped') } catch (err) { toast(err.message, 'error') }
        } }, icon('stop'), 'Stop continuous run')
        : h('button.btn.outline', { disabled: !d, title: 'Run a table whenever its upstream external tables advance', onClick: () => openContinuousDialog(d) }, icon('loop'), 'Run continuously'))
  }
  const off = on(['data', 'continuous'], render)
  render()
  return { el: root, close: off }
}

/** The way to run a shown plan, or the active run's progress. */
export function runNote() {
  const root = h('div.run-note')
  function render() {
    const d = state.data
    if (d?.mode === 'plan') return mount(root, planNote(d))
    // Following the branch also tells how its last run ended, unless it became the head.
    const ended = !state.commit && ['failed', 'cancelled'].includes(runStatus(state.run?.progress))
    mount(root, d && state.run && (d.mode === 'live' || ended) ? liveNote(state.run, d.replanError) : null)
  }
  on(['data', 'run'], render)
  // Paused, regaining focus still re-plans once.
  addEventListener('focus', () => {
    if (state.live) follow(true)
    else if (state.data?.mode === 'plan' && state.conn.status === 'ready') load()
  })
  render()
  return root
}

function planNote(d) {
  const t = planTotals(d.plans)
  const cost = [t.stages ? `${t.stages} ${t.stages === 1 ? 'stage' : 'stages'} to compute` : 'Everything would be reused',
    t.seconds > 0 && `~${seconds(t.seconds)}`, t.usd > 0 && `~$${t.usd.toFixed(2)}`].filter(Boolean).join(', ')
  return [
    t.errors.length > 0 && h('span.run-note-err', { title: t.errors.map(e => `${e.file}: ${e.error}`).join('\n') },
      icon('alert'), ` ${t.errors.length} not planned`),
    d.replanError && h('span.run-note-err', { title: `${d.replanError}\nShowing the last good plan.` },
      icon('alert'), ` ${clip(d.replanError.split('\n')[0])}`),
    d.checkout && d.head && h('button.btn.ghost.icon', { title: 'Changes\nWhat you edited since the last run: the open file, or every file', 'aria-label': 'Changes',
      onClick: () => localChanges(state.tab.startsWith('src:') ? state.tab.slice(4) : null) }, icon('diff')),
    // A run takes the checkout to the head; an older run's code is only planned.
    d.checkout ? h('button.btn.primary.small', { disabled: !d.head, title: d.head ? `Run a table with your local changes\n${cost}` : FIRST, onClick: () => openRunDialog(d) }, icon('play'), 'Run')
      : h('button.btn.outline.small', { title: `Show what this run stored\nRunning its code now: ${cost}`, onClick: () => show(d.commit === d.head ? null : d.commit) }, 'Show results')]
}

/** The followed run: its state and stage progress. Errors live in the drawer. */
function liveNote(run, broken) {
  const status = runStatus(run.progress), live = run.live
  const stages = live && `${live.completed_stages}/${live.completed_stages + live.pending_stages} stages`
  const active = ['queued', 'running', 'planning'].includes(status)
  // Cancel asks the owner to stop the run (`tl cancel`); the run then ends as
  // Cancelled and the next progress poll shows it.
  const cancel = active && h('button.btn.ghost.danger.run-cancel', { title: 'Cancel this run (tl cancel)',
    onClick: async e => {
      const button = e.currentTarget
      button.disabled = true
      try { await cancelRun(run.progress.run); toast('Cancellation requested') }
      catch (err) { toast(err.message, 'error'); button.disabled = false }
    } }, icon('stop'), 'Cancel')
  const rows = run.progress?.completed_rows != null && `${Intl.NumberFormat().format(run.progress.completed_rows)} rows`
  if (!active) return [h('span.run-note-err', icon('alert'), ` Last run ${status}`),
    h('button.btn.outline.small', { title: 'What stopped this run', onClick: () => layout({ bottomOpen: true, drawer: 'errors' }) }, 'Show errors')]
  return h('span.run-note-text', status || 'run', stages && `, ${stages}`, rows && `, ${rows}`,
    broken && h('span.run-note-err', { title: `${broken}\nThe graph is the head’s, so it may not mark this run’s progress.` }, icon('alert'), ' Local changes do not compile'), cancel)
}

const tableField = data => {
  const stored = (data.tables || []).map(t => t.name)
  return h('select.field', { required: true }, stored.map(name => h('option', { value: name, selected: name === state.table }, name)))
}

/** Run one table at the head of the branch; Pipeline then follows it. */
function openRunDialog(data) {
  const target = tableField(data)
  const dlg = dialog('Run',
    h('form.cont-form', { onSubmit: async e => {
      e.preventDefault()
      try {
        await startRun({ commit: data.head, target: target.value })
        dlg.close()
        set({ view: 'run', tab: 'lineage' })
      } catch (err) { toast(err.message, 'error') }
    } },
    h('label', 'Table', target),
    h('p.faint', `On ${data.branch}${state.local ? ', with your local changes' : ''}. Unchanged results are reused.`),
    h('div.apps-actions', h('button.btn.primary', { type: 'submit' }, icon('play'), 'Run'))))
  target.focus()
}

function openContinuousDialog(data) {
  const targetIn = tableField(data)
  const debounceIn = h('input.field.num', { type: 'number', min: '50', step: '50', value: '500', required: true })
  const dlg = dialog('Run Continuous',
    h('form.cont-form', {
      onSubmit: async e => {
        e.preventDefault()
        const target = targetIn.value.trim()
        const debounce_ms = Number(debounceIn.value) || 500
        if (!target) return
        try {
          await startContinuousRun({ target, debounce_ms })
          toast(`Continuous run started for ${target} (${debounce_ms} ms debounce)`)
          dlg.close()
        } catch (err) { toast(err.message, 'error') }
      },
    },
    h('label', 'Target', targetIn),
    h('label', 'Debounce (ms)', debounceIn),
    h('div.apps-actions', h('button.btn.primary', { type: 'submit' }, icon('loop'), 'Start Continuous'))))
  targetIn.focus()
}
