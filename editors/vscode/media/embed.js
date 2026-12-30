// The Workbench inside a VS Code webview. Everything below dist/ is the
// unchanged ui/ source. This page only supplies what a webview lacks:
// - a transport: each owner request goes to the extension host, which holds
//   the owner's address and credential (src/owner.js);
// - workers: the page cannot start a worker from its cross-origin asset URLs,
//   so each worker starts from a blob of its source;
// - editor integration: a button opens a source in VS Code's editor, the
//   selection follows its cursor and the theme follows VS Code.
import { useFetch } from './dist/session.js'
import { embed } from './dist/workbench/lib/platform.js'
import { state, set, go, select } from './dist/workbench/lib/store.js'
import { show, showCheckoutPlan, follow } from './dist/workbench/host.js'
import { begin } from './dist/workbench/begin.js'
import { definitionAt } from './definition.js'

const vscode = acquireVsCodeApi()
const dist = new URL('./dist/', import.meta.url)

// ---- transport ---------------------------------------------------------
const pending = new Map(), streams = new Map()   // streams: answers still arriving, by request id
let serial = 0
/** fetch(url, init) over the extension host. Resolves to a real Response. */
async function transport(url, init = {}) {
  // A message carries text or bytes, not a Blob or a stream.
  const given = init.body ?? null, body = given === null || typeof given === 'string' ? given : new Uint8Array(await new Response(given).arrayBuffer())
  const id = ++serial, signal = init.signal
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(signal.reason)
    pending.set(id, { resolve, reject })
    signal?.addEventListener('abort', () => {
      const stream = streams.get(id)
      if (!pending.delete(id) && !streams.delete(id)) return
      stream?.fail(signal.reason)
      vscode.postMessage({ type: 'abort', id })
      reject(signal.reason)
    }, { once: true })
    vscode.postMessage({ type: 'fetch', id, url, method: init.method || 'GET',
      headers: Object.fromEntries(new Headers(init.headers)), body })
  })
}
/** The body of answer `id`. The host sends on only as its parts are read (src/workbench.js). */
function arriving(id) {
  const parts = []
  let controller, ended = false, wake = () => {}
  streams.set(id, {
    add(part) { parts.push(part); wake() },
    end() { ended = true; wake() },
    fail(reason) { parts.length = 0; ended = true; controller.error(reason); wake() },
  })
  return new ReadableStream({
    start(given) { controller = given },
    async pull() {
      while (!parts.length && !ended) await new Promise(resolve => { wake = resolve })
      if (parts.length) {
        controller.enqueue(parts.shift())
        vscode.postMessage({ type: 'read', id })
      } else if (streams.delete(id)) controller.close()
    },
    // Whoever read enough of it, such as the first rows, ends the request.
    cancel() { if (streams.delete(id)) vscode.postMessage({ type: 'abort', id }) },
  }, { highWaterMark: 0 })
}
function answer({ type, id, status, headers, body, error, streaming }) {
  const stream = streams.get(id)
  if (stream) {
    if (type === 'chunk') return stream.add(body)
    if (!error) return stream.end()
    streams.delete(id)
    return stream.fail(Error(error))
  }
  const p = pending.get(id)
  if (!p) return
  pending.delete(id)
  if (error) return p.reject(Error(error))
  if (streaming) body = arriving(id)
  p.resolve(new Response([204, 304].includes(status) ? null : body, { status, headers }))
}

// ---- workers -------------------------------------------------------------
async function text(url) {
  const r = await fetch(url)
  if (!r.ok) throw Error(`${url}: HTTP ${r.status}`)
  return r.text()
}
const blob = source => URL.createObjectURL(new Blob([source], { type: 'text/javascript' }))
/** A classic worker with each `importScripts('/<path below ui>')` inlined. */
async function classic(path) {
  let source = await text(new URL(path, dist))
  for (const [call, spec] of [...source.matchAll(/importScripts\(\s*['"]\/([^'"]+)['"]\s*\)/g)]) {
    const inlined = await text(new URL(spec, dist))
    source = source.replace(call, () => inlined)
  }
  return blob(source)
}
/** A module worker: every relative import becomes a blob URL of its own source. */
async function moduleWorker(url, made = new Map(), stack = new Set()) {
  if (stack.has(url)) throw Error('Import cycle through ' + url)
  if (!made.has(url)) {
    stack.add(url)
    made.set(url, (async () => {
      let source = await text(url)
      const specs = new Set([...source.matchAll(/(?:from|import)\s*\(?\s*(['"])(\.{1,2}\/[^'"]+)\1/g)].map(m => m[2]))
      for (const spec of specs) {
        const dep = await moduleWorker(new URL(spec, url).href, made, stack)
        source = source.replaceAll(`'${spec}'`, `'${dep}'`).replaceAll(`"${spec}"`, `"${dep}"`)
      }
      return blob(source)
    })())
    await made.get(url)
    stack.delete(url)
  }
  return made.get(url)
}
async function workers() {
  const manifest = JSON.parse(await text(new URL('manifest.json', dist)))
  const entries = await Promise.all(Object.entries(manifest.workers).map(async ([path, isModule]) =>
    [path, isModule ? await moduleWorker(new URL(path, dist).href) : await classic(path)]))
  return Object.fromEntries(entries)
}

// ---- theme ---------------------------------------------------------------
// VS Code marks the body vscode-light, vscode-dark, vscode-high-contrast or
// vscode-high-contrast-light and updates it when the user switches themes.
const theme = () => document.body.classList.contains('vscode-light') ||
  document.body.classList.contains('vscode-high-contrast-light') ? 'light' : 'dark'
function followTheme() {
  set({ theme: theme() })
  new MutationObserver(() => { if (state.theme !== theme()) set({ theme: theme() }) })
    .observe(document.body, { attributes: true, attributeFilter: ['class'] })
}

// ---- editor integration -------------------------------------------------
// A click opens sources inside the Workbench, as in a browser. Only the VS Code
// buttons (lib/platform.js) open the checkout's file in the editor.
const openInEditor = (path, line) => vscode.postMessage({ type: 'open', path, line: line ?? null })

/** The table or operation under the editor's cursor becomes the selection. */
function cursor({ path, line, character }) {
  if (state.commit && state.commit !== state.data?.head) return
  const target = definitionAt(state.data, path, line, character)
  if (target && ((target.table ?? null) !== (state.sel.table ?? null) || target.node !== state.sel.node)) select(target)
}

// ---- navigation from commands ------------------------------------------
/** Apply `{commit, plan, view, tab, table, node}` from an extension command. */
function navigate(n) {
  if ('commit' in n && ((n.commit ?? null) !== state.commit || state.again)) show(n.commit ?? null)
  if (n.plan) showCheckoutPlan()
  if (n.view && n.view !== 'run') return set({ view: n.view })
  // A plan decision can name a column: `file.tlane:table.column`.
  const tables = state.data?.tables || []
  const t = tables.find(x => x.name === n.table) || tables.find(x => n.table?.startsWith(x.name + '.'))
  if (n.tab === 'data' && t) return go.data(t.name)
  go.lineage(t || n.node ? { table: t?.name, node: n.node ?? t?.row?.node } : undefined)
}

// ---- start -----------------------------------------------------------------
let started
addEventListener('message', ({ data }) => {
  if (['response', 'chunk', 'end'].includes(data?.type)) return answer(data)
  if (!started) return
  if (data?.type === 'navigate') started.then(() => navigate(data.navigation))
  if (data?.type === 'cursor') started.then(() => cursor(data))
  // A plan of the checkout re-plans what the owner reads from disk: a save is a change.
  if (data?.type === 'saved') follow(true)
})
async function start() {
  useFetch(transport)
  embed(await workers(), { openFile: openInEditor, openView: query => vscode.postMessage({ type: 'view', query }) })
  followTheme()
  const mode = await (await transport('/mode.json')).json()
  const initial = JSON.parse(document.body.dataset.navigation || '{}')
  await begin({ token: null, address: initial.project ?? mode.project, branch: initial.branch || mode.branch, commit: initial.commit })
  navigate(initial)
}
started = start()
started.then(() => vscode.postMessage({ type: 'ready' }), error => {
  document.getElementById('app').textContent = 'Workbench failed to start: ' + (error?.message ?? error)
  vscode.postMessage({ type: 'failed', message: String(error?.message ?? error) })
})
