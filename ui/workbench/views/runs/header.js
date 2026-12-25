// Run crumb, the last step of the top bar's project / branch / run path. It
// names the run the Explorer, tabs and drawer show.
import { h, icon, mount } from '../../lib/h.js'
import { state, on } from '../../lib/store.js'
import { short, when } from '../../lib/format.js'
import { runStatus, live, revisionOf, show, LOCAL } from '../../host.js'
import { subscribe, rows } from './commits.js'
import { switcher } from './switcher.js'

export function header() {
  const el = h('div#moment')
  function render() {
    const d = state.data
    if (!d) return mount(el, h('span.faint', 'Loading…'))
    const local = revisionOf(d) === LOCAL
    // Picked rather than followed: later runs of the branch will not show by themselves.
    const older = !local && Boolean(state.commit)
    // The active run has no commit yet.
    const active = d.mode === 'live' && live(state.run) ? state.run : null
    const c = rows().find(r => r.commit === d.commit)
    const status = local ? 'local' : active ? 'running' : c?.status ?? (state.run && !older ? runStatus(state.run.progress) : null)
    const title = local ? 'Local changes' : active ? active.run_message || 'Run ' + short(active.progress?.run) : c?.title ?? 'Commit ' + short(d.commit)
    mount(el,
      h('button.mo-pick#switch-run', { 'aria-haspopup': 'listbox', title: [d.branch, title, c && !local && when(c.created_at)].filter(Boolean).join('\n'),
        onClick: e => switcher(e.currentTarget, { branches: true }) },
      h('span.mo-branch', d.branch), h('span.mo-title', title),
      // A good run needs no mark; Local changes say so in the title.
      d.mode === 'plan' && !local && h('span.mo-status', 'planned again'),
      status && !['complete', 'succeeded', 'local'].includes(status) && h('span.mo-status.' + status, h('i.dot.' + status), status), icon('down', 'small')),
      older && h('button.btn.ghost.icon#latest', { title: 'Go to the latest run', onClick: () => show(null) }, icon('refresh')))
  }
  on(['data', 'run', 'branch', 'local'], render)
  subscribe(render)
  render()
  return el
}
