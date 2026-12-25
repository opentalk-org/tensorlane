// Project switcher: the project crumb of the top bar. Each project is served
// under its own `/v1/<project>/` by its own owner, so switching
// navigates to that project and the page reloads every view from scratch.
import { h, icon } from '../lib/h.js'
import { picker } from './picker.js'
import { ago } from '../lib/format.js'
import { runStatus, site } from '../host.js'

let ctx = { token: null, project: null, listed: false }

/** Called once by main.js with the page's credentials and project. */
export function initProjects(token, project, listed) { ctx = { token, project, listed } }

export const selectedProject = () => ctx.project

/** Projects this bearer may open. */
export const listProjects = token => site(token).projects()

/** The page URL of a project; the token stays in this tab's session storage. */
export function projectUrl(name) {
  sessionStorage.setItem('tensorlane.project', name)
  return '/?project=' + encodeURIComponent(name)
}

// States that cannot be opened here: the short label and why.
const BLOCKED = {
  empty: ['never run', 'No local store yet: run a tl command in this project first'],
  hosted: ['hosted', 'Uses a hosted store: open that server’s Workbench'],
}

/** The top-bar crumb. Without a listing it is a plain label. */
export function projectCrumb(name) {
  // A listing names projects by folder; the owner names its repository.
  const label = (ctx.listed ? ctx.project : name) ?? name ?? '…'
  if (!ctx.listed) return h('span.crumb', { title: 'Project' }, label)
  return [h('a.crumb.to-projects', { title: 'All projects', 'aria-label': 'All projects', href: '/?projects' }, icon('folder')), h('span.crumb-sep', '/'),
    h('button.crumb.proj-crumb', { title: 'Switch project', 'aria-haspopup': 'listbox', onClick: e => open(e.currentTarget) }, h('span', label), icon('down'))]
}

let opening = false

async function open(anchor) {
  if (opening) return
  opening = true
  let projects, foot = null
  try {
    const all = await listProjects(ctx.token)
    // Those that can be opened come first.
    projects = [...all.filter(p => !BLOCKED[p.state]), ...all.filter(p => BLOCKED[p.state])]
  } catch (error) {
    projects = []
    foot = 'Projects unavailable: ' + error.message
  } finally { opening = false }
  picker(anchor, {
    items: projects, text: p => p.name, row, choose: go, placeholder: 'Find a project…', foot,
    active: projects.find(p => p.name === ctx.project),
    extra: h('a.proj-all', { href: '/?projects' }, 'All projects'),
  })
}

function go(project) {
  if (project.name === ctx.project) return
  location.assign(projectUrl(project.name))
}

function row(p, active) {
  // Local scans report an overview row; hosted listings an owner summary.
  const o = p.overview, s = p.summary
  const run = o ? { ok: 'succeeded' }[o.run?.state] || o.run?.state : s?.run ? runStatus(s.run) : null
  const at = o?.updated_at ?? s?.updated_at, blocked = BLOCKED[p.state]
  return h('div', { 'aria-selected': String(active), class: [p.name === ctx.project && 'current', blocked && 'blocked'].filter(Boolean).join(' '),
    'aria-disabled': String(Boolean(blocked)), title: blocked?.[1] ?? '' },
    h('i.dot', { class: run || '', title: run || '' }), h('span.proj-name', p.name),
    p.branch !== 'main' && h('span.proj-branch.faint', p.branch), h('span.grow'),
    h('span.proj-meta.faint', blocked ? blocked[0] : at && ago(at)))
}
