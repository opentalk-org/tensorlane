// A view as a whole page (its own link) or in a tab. Only the trusted page talks to the project owner.
// Repository scripts run in their own opaque document with no Workbench UI.
import { h, mount, loading } from '../../lib/h.js'
import { state } from '../../lib/store.js'
import { CHECKOUT, connect, db, projectName, LOCAL } from '../../host.js'
import { viewClient } from './bundle.js'
import { bridge } from './bridge.js'
import { describes } from '../../lib/screen.js'

/** The HTML `tl ui show page.html` handed to this window. */
async function shownPage(id) {
  const response = await fetch('/screen/page/' + encodeURIComponent(id))
  const text = await response.text()
  if (!response.ok) throw Error(text)
  return text
}

/** Open the project's `view` as the whole page. */
export async function showView({ token, address, branch, commit, view }) {
  document.title = view.replace(/^views\//, '')
  connect(token, address)
  mount(document.body, loading('Opening view…'))
  // Resolve an unpinned URL once. A checkout reads the branch head's data.
  const [latest] = await db(branch).log({ limit: 1 }), head = latest?.commit ?? null
  const shown = commit === LOCAL ? head : commit || head
  await openDocument(document.body, { key: 'html', branch, commit: shown, at: commit === LOCAL ? CHECKOUT : shown, head, view })
}

/**
 * Show a view, or the page `shown` by the command line under its `title`, in
 * `root`, reading `commit` and the view's source `at` a version. `key` names it for `tl ui state`, and `active`
 * says whether it is still wanted once its source arrived. Returns its removal.
 * @param {{ key: string, branch: string, commit: string | null, at?: any, head?: string | null, view?: string, shown?: string | null, title?: string, active?: () => boolean }} ask
 */
export async function openDocument(root, ask) {
  const { key, branch, commit, at, head = state.data?.head, view = '', shown = null, title = '', active = () => true } = ask
  const name = shown ? title || 'Page' : view.replace(/^views\//, '')
  // The newest version is read live. An older one, or no version yet, stays as it is.
  const older = Boolean(commit) && commit !== head
  const [html, client] = await Promise.all([
    shown ? shownPage(shown) : db(branch).code.read(view, { at: at ?? undefined }), viewClient({ project: projectName(), branch, commit: older ? commit : null })])
  if (!active()) return () => {}
  const frame = h('iframe.view-document', {
    sandbox: 'allow-scripts', title: name, src: '/workbench/views/custom/frame.html',
  })
  window.addEventListener('message', onMessage)
  frame.addEventListener('load', () => frame.contentWindow.postMessage({ html, client }, '*'), { once: true })
  mount(root, frame)
  /** @type {Map<number, (value: any) => void>} */
  const asked = new Map()
  let serial = 0
  // The document describes itself (client.js); one that is still starting does not answer yet.
  const forget = describes(key, { describe: full => new Promise(resolve => {
    const id = ++serial
    const done = value => { asked.delete(id); resolve(value) }
    asked.set(id, done)
    frame.contentWindow?.postMessage({ __tl: true, type: 'describe', id, full }, '*')
    setTimeout(() => done({ loading: true }), 1000)
  }) })

  const reply = data => frame.contentWindow?.postMessage({ __tl: true, ...data }, '*')
  const requests = bridge(reply, older)
  function onMessage(event) {
    const said = event.data
    if (event.source !== frame.contentWindow || said?.__tl !== true) return
    if (said.type === 'described') asked.get(said.id)?.(said.value)
    else if (said.type === 'fetch') requests.fetch(said)
    else if (said.type === 'stop') requests.stop(said.id)
  }

  return () => {
    window.removeEventListener('message', onMessage)
    requests.close()
    forget()
    frame.remove()
  }
}
