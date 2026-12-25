// Projects overview: the home page of a multi-project Workbench. One row per
// listed project from one batched `projects` request (catalog peeks on the
// host, never an owner per row). Whether the plan is current is checked only
// on demand per project, by that project's owner.
import { h, icon, mount } from '../lib/h.js'
import { folderIcon } from '../lib/fileicons.js'
import { ago, bytes, short } from '../lib/format.js'
import { otherProject, runStatus, site as projectsOf } from '../host.js'
import { projectUrl } from './projects.js'
import { projectSearch } from './search.js'
import { removeData } from './remove.js'
import { menu } from './menu.js'
import { site } from './site.js'
import { describes } from '../lib/screen.js'

const CHECKS = 'tensorlane.plan-checks', FOLDERS = 'tensorlane.overview.folders', LAYOUT = 'tensorlane.overview.layout'
/** @type {[string, string][]} */
const FILTERS = [['all', 'All'], ['failing', 'Failing'], ['stale', 'Stale'], ['running', 'Running']]
const BLOCKED = new Set(['hosted', 'empty', 'removing', 'removed', 'failed'])
const STATE = {
  ready: 'Opens on first use',
  empty: 'No local store yet: run a tl command in this project first',
  hosted: 'Uses a hosted store: open that server’s Workbench',
  removing: 'Its data is being removed',
  removed: 'Its data was removed; restart the server for a new store',
}

const loadChecks = () => { try { return JSON.parse(localStorage.getItem(CHECKS)) || {} } catch { return {} } }
const saveChecks = checks => localStorage.setItem(CHECKS, JSON.stringify(checks))

/** A project's run state from a local overview row or a hosted summary. */
function runOf(p) {
  if (p.overview?.run) return p.overview.run
  const run = p.summary?.run
  return run ? { state: { succeeded: 'ok' }[runStatus(run)] || runStatus(run), finished_at: null } : null
}
const headAge = p => p.overview?.updated_at ?? p.summary?.updated_at

/**
 * The recorded plan check, valid while the head and the checkout fingerprint
 * it was made against still hold. `changed` marks a check the checkout or a
 * run has overtaken.
 */
function verdict(p, checks) {
  const c = checks[p.name]
  if (!c) return null
  const changed = c.head !== (p.overview?.head ?? null) || ('fingerprint' in p && c.fingerprint !== p.fingerprint)
  return { ...c, changed }
}

/** `current` when every .tlane file plans without errors and with nothing to compute. */
function judge(answer) {
  const errors = answer.plans.filter(x => x.error)
  const work = answer.plans.filter(x => x.summary?.stages.length)
  return {
    current: !errors.length && !work.length,
    detail: errors.length ? errors.map(x => `${x.file}: ${x.error}`).join('\n')
      : work.map(x => `${x.file}: ${x.summary.stages.length} stages to run`).join('\n'),
    fingerprint: answer.fingerprint ?? null,
  }
}

export function overview(token, mode) {
  const list = h('div')
  const status = h('span.faint')
  const filters = h('div.seg', { role: 'group', 'aria-label': 'Filter projects' })
  let grouped = localStorage.getItem(LAYOUT) === 'folders'
  const layouts = h('div.seg.pj-layout', { role: 'group', 'aria-label': 'Layout' })
  const tableArea = h('div.hist-body', list)
  // Search indexes are built by `tl ui --scan`; a hosted server lists only.
  const search = mode.hosted ? null : projectSearch(token, active => { tableArea.hidden = active })
  const page = h('div.site-page.site-list', h('div.viewbar', filters, status, h('span.grow'), search?.el, layouts), search?.found, tableArea)
  site(page, mode)

  let projects = [], filter = 'all', checks = loadChecks(), timer, checking = new Set()
  const matches = (p, f) => {
    const run = runOf(p)?.state, v = verdict(p, checks)
    if (f === 'failing') return run === 'failed' || run === 'interrupted' || Boolean(p.overview?.error)
    if (f === 'running') return run === 'running'
    if (f === 'stale') return Boolean(v && (v.changed || !v.current)) || p.deps?.behind > 0
    return true
  }

  async function refresh() {
    clearTimeout(timer)
    try {
      projects = await projectsOf(token).projects({ fingerprints: Object.keys(checks) })
      status.textContent = ''
    } catch (error) {
      status.textContent = 'Projects unavailable: ' + error.message
    }
    render()
    const busy = projects.some(p => runOf(p)?.state === 'running')
    if (!document.hidden) timer = setTimeout(refresh, busy ? 4000 : 30000)
  }
  document.addEventListener('visibilitychange', () => { if (!document.hidden) refresh() })

  async function check(p) {
    checking.add(p.name)
    render()
    try {
      const answer = await otherProject(p.name, p.branch, token).planFiles()
      checks[p.name] = { head: p.overview?.head ?? null, at: Date.now() / 1000, ...judge(answer) }
    } catch (error) {
      checks[p.name] = { head: p.overview?.head ?? null, at: Date.now() / 1000, current: false, failed: true,
        detail: error.message, fingerprint: p.fingerprint ?? null }
    }
    saveChecks(checks)
    checking.delete(p.name)
    // The check may have opened the owner: list again for its state and fingerprint.
    await refresh()
  }

  const folderOf = p => p.name.slice(0, Math.max(0, p.name.lastIndexOf('/')))
  const leaf = p => p.name.slice(p.name.lastIndexOf('/') + 1)
  const cannotOpen = p => BLOCKED.has(p.state)
  // Folders the user opened or closed; others open when something in them can be opened.
  const toggled = JSON.parse(localStorage.getItem(FOLDERS) || '{}')
  const isOpen = (dir, items) => filter !== 'all' || (toggled[dir] ?? items.some(p => p.state !== 'empty'))

  function render() {
    mount(layouts, [false, true].map(value => {
      const [ic, title] = value ? ['folder', 'Folders'] : ['list', 'List']
      return h('button', { title, 'aria-label': title,
      class: grouped === value ? 'active' : '', 'aria-pressed': String(grouped === value),
      onClick: () => { grouped = value; localStorage.setItem(LAYOUT, value ? 'folders' : 'list'); render() } }, icon(ic))
    }))
    // A filter that matches nothing is not offered, unless it is the chosen one.
    const offered = FILTERS.map(([key, label]) => ({ key, label, n: projects.filter(p => matches(p, key)).length }))
      .filter(({ key, n }) => key === 'all' || n || key === filter)
    filters.hidden = offered.length < 2
    mount(filters, offered.map(({ key, label, n }) => h('button', { class: filter === key ? 'active' : '',
      'aria-pressed': String(filter === key), onClick: () => { filter = key; render() } }, `${label} ${n}`)))
    const shown = projects.filter(p => matches(p, filter))
    if (!shown.length) return mount(list, !status.textContent && h('div.empty', projects.length ? 'No project matches this filter' : 'No projects found'))
    const rows = grouped
      ? [...Map.groupBy(shown, folderOf)].flatMap(([dir, items]) => {
        const open = isOpen(dir, items)
        return [dir && folder(dir, items, open), ...(!dir || open ? items.map(p => row(p, leaf(p), dir ? 1 : 0)) : [])]
      })
      // Projects that open come first, latest run on top; the rest by name.
      : shown.toSorted((a, b) => Number(cannotOpen(a)) - Number(cannotOpen(b)) || (headAge(b) || 0) - (headAge(a) || 0) || a.name.localeCompare(b.name))
        .map(p => row(p, [h('span.pj-path', p.name.slice(0, p.name.length - leaf(p).length)), leaf(p)], 0))
    mount(list, h('table.hist.pj', h('colgroup', h('col.pj-c1'), h('col.pj-c2'), h('col.pj-c3'), h('col'), h('col.pj-c5')),
      h('thead', h('tr', h('th', 'Project'), h('th', 'Last run'), h('th.num', 'Storage'), h('th', 'Status'), h('th'))), h('tbody', rows)))
  }

  describes('projects', { describe: () => ({ filter, searched: search?.text() || null, errors: status.textContent ? [status.textContent] : [], loading: !projects.length && !status.textContent,
    projects: projects.filter(p => matches(p, filter) && !cannotOpen(p)).map(p => p.name) }) })

  function folder(dir, items, open) {
    const toggle = () => { toggled[dir] = !open; localStorage.setItem(FOLDERS, JSON.stringify(toggled)); render() }
    return h('tr.pj-dir', { tabindex: 0, 'aria-expanded': String(open), onClick: toggle,
      onKeydown: e => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); toggle() } } },
    h('td', { colSpan: 5 }, h('span.pj-name', icon('chevron', 'chev'), folderIcon(open), dir, h('span.faint', String(items.length)))))
  }

  function row(p, name, depth) {
    const o = p.overview || {}, run = runOf(p), v = verdict(p, checks), blocked = cannotOpen(p)
    const open = () => { if (!blocked) location.assign(projectUrl(p.name)) }
    const notes = [
      checking.has(p.name) ? h('span.faint', 'Planning…')
        : v && h('span', { class: v.changed ? 'faint' : v.current ? 'ok' : 'stale', title: v.detail || '' },
          v.changed ? 'changed since check' : v.failed ? 'check failed' : v.current ? 'plan is current' : 'work pending'),
      p.deps?.behind > 0 && h('span.stale', { title: 'Pinned dependencies older than their upstream’s head' }, `${p.deps.behind} ${p.deps.behind === 1 ? 'pin' : 'pins'} behind`),
      !['open', 'ready', 'empty'].includes(p.state) && h('span.faint', p.state),
      o.error && h('span.bad', 'unreadable'),
    ]
    return h('tr.pj-row', { role: 'link', tabindex: blocked ? -1 : 0, class: blocked ? 'blocked' : '',
      title: o.error || p.removal?.error || STATE[p.state] || '', onClick: open,
      onKeydown: e => { if (e.key === 'Enter' && e.target === e.currentTarget) open() } },
    h('td', h('span.pj-name', { class: depth ? 'nested' : '' }, icon('graph'), h('span.pj-text', { title: p.name }, name), p.branch !== 'main' && h('span.faint', p.branch))),
    h('td', p.state === 'empty' ? h('span.faint', 'never') : run && h('span.pj-run', { title: [run.state, run.message, run.error].filter(Boolean).join('\n') },
      h('i.dot', { class: { ok: 'succeeded', failed: 'failed', running: 'running', interrupted: 'stale' }[run.state] || '' }),
      run.state !== 'ok' && h('span', { class: run.state === 'failed' ? 'bad' : '' }, run.state), ago(run.finished_at || headAge(p)))),
    h('td.num', o.storage_bytes != null && (o.storage_partial ? '≥ ' : '') + bytes(o.storage_bytes)),
    h('td', h('span.pj-notes', notes)),
    h('td', !blocked && h('button.btn.ghost.icon.small', { title: 'More actions', 'aria-label': `More actions for ${p.name}`, 'aria-haspopup': 'menu',
      onClick: e => { e.stopPropagation(); menu(e.currentTarget, [
        { label: v ? 'Check plan again' : 'Check plan', title: 'Plan the checkout now (opens this project’s owner)', run: () => check(p) }, '-',
        { label: 'Remove data…', danger: true, title: 'Delete this project’s Tensorlane data; Git and sources stay', run: () => removeData(token, p.name, refresh, mode.hosted) }]) } }, icon('more'))))
  }

  refresh()
}
