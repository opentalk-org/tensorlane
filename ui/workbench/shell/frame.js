// Application frame. Every region has one scope:
//   top bar      project, branch and run, the pages, and the bar's own tools
//   sidebar      files of the shown run; the drawer shows that run only
import { runFailures, failedAssignments } from '../modes.js'
import { projectCrumb } from './projects.js'
import { backCrumb } from '../views/deps/imports.js'
import { h, icon, mount } from '../lib/h.js'
import { state, set, on, layout, sideShown, toggleSide } from '../lib/store.js'
import { shortcut } from '../lib/platform.js'
import { load } from '../host.js'
import { count } from '../lib/format.js'
import { agentButton } from '../screen/person.js'

const PAGES = [['run', 'layers', 'Pipeline', '1'], ['history', 'history', 'History', '2'], ['compare', 'diff', 'Changes'],
  ['fleet', 'server', 'Fleet', '4'], ['storage', 'disk', 'Storage', '5']]

/** A drag handle that resizes one pane edge; `axis` is 'x' or 'y'. */
export function resizer(axis, key, sign, min, max) {
  const el = h('div.resizer.' + axis, { role: 'separator', title: 'Drag to resize' })
  el.addEventListener('pointerdown', e => {
    e.preventDefault()
    el.setPointerCapture(e.pointerId)
    el.classList.add('drag')
    document.body.classList.add('resizing-' + axis)
    const start = axis === 'x' ? e.clientX : e.clientY, size = state.layout[key]
    el.onpointermove = m => layout({ [key]: Math.round(Math.min(max(), Math.max(min, size + sign * ((axis === 'x' ? m.clientX : m.clientY) - start)))) })
    el.onpointerup = () => { el.onpointermove = null; el.classList.remove('drag'); document.body.classList.remove('resizing-' + axis) }
  })
  return el
}

export function frame({ header, explorer, stage, drawer }) {
  const side = h('aside#side', explorer, resizer('x', 'side', 1, 180, () => innerWidth - 360))
  const drawerEl = h('section#drawer', drawer)
  const center = h('main#center', stage, resizer('y', 'bottom', -1, 100, () => innerHeight - 160), drawerEl)
  const workspace = h('div#workspace', h('div#wsbody', side, center))
  const app = document.getElementById('app')
  mount(app, topbar(header), workspace)

  function apply() {
    const l = state.layout, run = state.view === 'run'
    document.documentElement.dataset.theme = state.theme
    workspace.classList.toggle('scoped', run)
    side.hidden = !run || !sideShown()
    side.style.width = Math.max(180, Math.min(l.side, innerWidth - 420)) + 'px'
    center.classList.toggle('drawer-open', run && l.bottomOpen)
    drawerEl.style.height = l.bottom + 'px'
  }
  on(['layout', 'theme', 'view'], apply)
  addEventListener('resize', apply)
  // On a small screen the Explorer covers the page: opening something there closes it.
  on(['tab', 'view'], () => { if (state.layout.sideNarrow) layout({ sideNarrow: false }) })
  apply()
}

function topbar(header) {
  const left = h('div.brand'), right = h('div.top-actions'), nav = h('nav#activity', { 'aria-label': 'Pages' })
  function render() {
    const d = state.data
    mount(left, h('button.btn.ghost.icon#side-toggle', { title: state.view === 'run' ? `Toggle sidebar (${shortcut('⌘B')})` : 'Only Pipeline has a sidebar', disabled: state.view !== 'run',
        'aria-pressed': String(state.view === 'run' && Boolean(sideShown())), onClick: toggleSide }, icon('sidebar')),
      backCrumb(), projectCrumb(d?.project))
    mount(nav, PAGES.map(([id, ic, name, key]) => h('button.act', { class: state.view === id ? 'active' : '', 'data-view': id, 'aria-label': name,
      'aria-current': state.view === id ? 'page' : null, title: name + (key ? ` (${key})` : ''),
      // Changes opens on the shown run, not on the pair compared last.
      onClick: () => set({ view: id, ...(id === 'compare' ? { changes: null } : {}) }) }, icon(ic), h('span', name))))
    const errors = state.commit ? 0 : runFailures(state.run).length + failedAssignments(state.run).reduce((n, f) => n + f.rows.length, 0)
    const panelOpen = state.view === 'run' && state.layout.bottomOpen
    const panel = drawer => set({ view: 'run', layout: { ...state.layout, bottomOpen: drawer ? true : !panelOpen, ...(drawer ? { drawer } : {}) } })
    const tool = (id, ic, title, run, on = null) => h('button.btn.ghost.icon', { 'data-tool': id, title, 'aria-label': title, 'aria-pressed': on == null ? null : String(on), onClick: run }, icon(ic))
    mount(right,
      // Only what needs attention: a lost connection, and errors of the run.
      state.conn.status === 'error' && h('span.top-bad', { title: 'Disconnected' }, icon('alert'), h('span', 'Disconnected')),
      errors > 0 && h('button.btn.ghost.top-bad', { title: 'Show the errors', onClick: () => panel('errors') }, icon('alert'), h('span', `${count(errors)} ${errors === 1 ? 'error' : 'errors'}`)),
      h('button.btn.cmd', { 'data-action': 'palette', title: `Search runs, tables and ops (${shortcut('⌘K')})`, 'aria-label': 'Search runs, tables and ops' },
        icon('search'), h('span.grow', 'Search'), h('kbd', shortcut('⌘K'))),
      tool('reload', 'refresh', 'Reload', () => load()),
      tool('live', state.live ? 'pause' : 'play', state.live ? 'Pause auto-refresh' : 'Resume auto-refresh', () => set({ live: !state.live })),
      tool('panel', 'panel', `Logs, errors and calls (${shortcut('⌘J')})`, () => panel(), panelOpen),
      agentButton(),
      tool('theme', state.theme === 'dark' ? 'sun' : 'moon', `${state.theme === 'dark' ? 'Light' : 'Dark'} theme`, () => set({ theme: state.theme === 'dark' ? 'light' : 'dark' })))
  }
  on(['data', 'branch', 'layout', 'theme', 'live', 'view', 'run', 'conn', 'commit'], render)
  render()
  return h('header#top', h('div.top-path', left, header), nav, right)
}
