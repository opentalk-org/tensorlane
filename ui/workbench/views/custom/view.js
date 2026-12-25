// Views are ordinary links. Listing a revision never runs its HTML.
import { h, icon, mount, empty, loading, failure } from '../../lib/h.js'
import { state, go } from '../../lib/store.js'
import { scope } from '../../lib/life.js'
import { db, sourceSnapshot } from '../../host.js'
import { selectedProject } from '../../shell/projects.js'
import { dialog } from '../../shell/dialog.js'
import { toast } from '../../shell/toast.js'
import { viewOpener } from '../../lib/platform.js'

function viewUrl(snapshot, path) {
  const url = new URL(location.href)
  url.search = snapshot.query
  const project = selectedProject()
  if (project) url.searchParams.set('project', project)
  url.searchParams.set('view', path)
  url.hash = ''
  return url.href
}

async function copyLink(href) {
  try {
    await navigator.clipboard.writeText(href)
  } catch {
    const field = h('input.field.mono', { readOnly: true, value: href, 'aria-label': 'View link' })
    dialog('Copy link', h('p', 'Automatic copying is unavailable. Copy the selected link manually.'), field)
    field.select()
    return
  }
  toast('Link copied')
}

export function render(_tab, root) {
  const sc = scope()
  let snapshot, added = false   // added: the list was drawn while Local changes existed
  const list = h('div.cv-list.scroll')
  mount(root, h('div.viewbar', h('span.grow'),
    h('button.btn.ghost.icon', { title: 'Reload', onClick: () => refresh(snapshot) }, icon('refresh'))), list)

  const refresh = sc.latest(async ({ signal, active }, next) => {
    snapshot = next
    added = Boolean(state.local)
    mount(list, loading('Loading views…'))
    if (!next) return
    try {
      const views = next.at ? await db(next.branch).apps.views({ at: next.at, signal }) : []
      if (!active()) return
      if (!views.length) return mount(list, empty('No views here', 'A view is an HTML page over this project’s tables. Add one as views/<name>.html in the project folder to list it.'
        + (!next.local && state.local ? ' This run has none; choose Local changes in the run switcher to see files added since.' : '')))
      const open = viewOpener()   // inside VS Code the link has no address to follow or copy
      mount(list, views.map(path => {
        const name = path.slice('views/'.length)
        const href = viewUrl(next, path)
        return h('div.cv-row',
          h('a.cv-link', { href, title: path, onClick: e => {
            // A modified click keeps the browser's own meaning: another tab, window or download.
            if (!open && (e.metaKey || e.ctrlKey || e.shiftKey || e.altKey)) return
            e.preventDefault()
            open ? open(new URL(href).search) : go.page('view:' + path)
          } }, icon('external'), name),
          !open && h('button.btn.ghost', { title: 'Copy link', onClick: () => copyLink(href) }, icon('copy'), 'Copy link'))
      }))
    } catch (error) {
      if (active()) mount(list, failure(error, () => refresh(next)))
    }
  })

  function sync() {
    const next = sourceSnapshot()
    if (next && next.query === snapshot?.query && next.fingerprint === snapshot.fingerprint && added === Boolean(state.local)) return
    refresh(next)
  }
  sc.on(['data', 'branch', 'commit', 'local'], sync)
  sync()
  return sc.dispose
}
