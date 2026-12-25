// Entry point: authenticate, restore navigation from the URL, build the
// frame and load the selected commit.
import { h, icon, mount, failure } from './lib/h.js'
import { state } from './lib/store.js'
import { LOCAL } from './host.js'
import { allowApps } from './views/apps/run.js'
import { overview } from './shell/overview.js'

const hash = new URLSearchParams(location.hash.slice(1))
const query = new URLSearchParams(location.search)
const passed = hash.get('token'), linked = hash.get('show')
hash.delete('token')
hash.delete('show')
history.replaceState(null, '', location.pathname + location.search + (hash.size ? '#' + hash : ''))
document.documentElement.dataset.theme = state.theme

async function start() {
  const mode = await fetch('/mode.json').then(r => r.json())
  allowApps(mode.apps)
  if (!mode.hosted) {
    const project = mode.projects ? query.get('project') : null
    const list = mode.projects && (query.has('projects') || !project)
    // `tl ui state` and `tl ui show` reach this tab from here on.
    const { connect, resume } = await import('./screen/connect.js')
    await connect(list ? 'projects' : query.has('view') ? 'html' : 'workbench', mode)
    await (list ? overview(null, mode) : begin(mode, null, project))
    return resume(linked && JSON.parse(linked), mode)
  }
  // Credentials are only used by the hosted server.
  if (passed) sessionStorage.setItem('tensorlane.token', passed)
  const token = sessionStorage.getItem('tensorlane.token')
  const project = query.get('project') || sessionStorage.getItem('tensorlane.project')
  if (token && query.has('projects')) return overview(token, mode)
  const denied = sessionStorage.getItem('tensorlane.denied')
  sessionStorage.removeItem('tensorlane.denied')
  if (!token || !project) return login(mode, denied ? 'Access denied. Check the project and token.' : '')
  return begin(mode, token, project)
}

/** Build the frame once credentials are known; a failed first load returns to login. */
async function begin(mode, token, project) {
  const base = project ? '/v1/' + encodeURIComponent(project) + '/ui/' : '/api/'
  const branch = query.get('branch') || mode.branch
  const commit = query.get('local') === '1' ? LOCAL : query.get('commit')
  const view = query.get('view')
  if (view) {
    try {
      const { showView } = await import('./views/custom/page.js')
      return await showView({ base, token, address: project ?? mode.project, branch, commit, view })
    } catch (error) {
      if (!mode.hosted || !/denied|403/i.test(error.message))
        return mount(document.body, failure(error, () => location.reload()))
    }
  } else {
    const { begin } = await import('./begin.js')
    await begin({ base, token, project, address: project ?? mode.project, branch, commit, listed: Boolean(mode.projects), hash: hash.toString(),
      table: query.get('table'), source: query.get('source'), line: query.has('line') ? Number(query.get('line')) : null })
    if (!mode.hosted || state.conn.status !== 'error' || !/denied|403/i.test(state.conn.error?.message)) return
  }
  sessionStorage.removeItem('tensorlane.token')
  sessionStorage.setItem('tensorlane.denied', '1')
  location.reload()
}

function login(mode, message = '') {
  const projectIn = h('input.field', { name: 'project', autocomplete: 'off', required: true, value: query.get('project') || '' })
  const tokenIn = h('input.field', { name: 'token', type: 'password', autocomplete: 'off', required: true })
  const note = h('p.err', { role: 'alert' }, message)
  const form = h('form.login.float', {
    onSubmit: e => {
      e.preventDefault()
      const project = projectIn.value.trim(), token = tokenIn.value.trim()
      sessionStorage.setItem('tensorlane.token', token)
      sessionStorage.setItem('tensorlane.project', project)
      if (query.has('projects')) return overview(token, mode)
      begin(mode, token, project)
    },
  },
  h('div.brand', icon('graph'), 'Tensorlane'),
  h('h1', 'Connect to the Workbench'),
  h('label', 'Project', projectIn),
  h('label', 'Access token', tokenIn), note,
  h('button.btn.primary', { type: 'submit' }, 'Connect'))
  mount(document.getElementById('app'), h('div.loginwrap', form))
  ;(!projectIn.value ? projectIn : tokenIn).focus()
}

start().catch(e => mount(document.getElementById('app'), h('div.state.error', h('strong', 'Workbench failed to start'), h('p', e.message))))
