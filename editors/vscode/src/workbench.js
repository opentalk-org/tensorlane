// One embedded Workbench per project: the ui/workbench modules in a webview,
// reaching the owner through the extension host (owner.js). Commands open it
// at a view; its VS Code buttons open sources in the editor; its selection
// follows the editor's cursor. A temporary preview opens a second Workbench on the
// preview's own store, so no feature has a second implementation here.
const fs = require('node:fs')
const path = require('node:path')
const { owner } = require('./owner')

// The webview runs only packaged files, and talks to nothing but this host.
// 'wasm-unsafe-eval' compiles the Tree-sitter grammars (it allows no eval).
// Workers start from blobs (media/embed.js) because asset URLs are cross-origin.
function policy(source) {
  return [`default-src 'none'`, `script-src ${source} 'wasm-unsafe-eval' blob:`, `worker-src blob:`,
    `connect-src ${source}`, `style-src ${source} 'unsafe-inline'`, `img-src ${source} data: blob:`,
    `media-src blob:`, `font-src ${source}`, `base-uri 'none'`, `form-action 'none'`].join('; ')
}
exports.policy = policy

/** Bytes of a stream on their way to a page that has not read them. */
const WINDOW = 1 << 20

const escape = text => text.replace(/[&<>"']/g, c => `&#${c.charCodeAt(0)};`)

/** The webview page: the Workbench's own stylesheets and the embedding entry. */
function page(v, web, media, navigation) {
  const asset = file => web.asWebviewUri(v.Uri.joinPath(media, file)).toString()
  const manifest = JSON.parse(fs.readFileSync(path.join(media.fsPath, 'dist/manifest.json'), 'utf8'))
  const css = [...manifest.css.map(file => 'dist/' + file), 'embed.css']
  return `<!DOCTYPE html><html lang="en" data-theme="dark"><head><meta charset="utf-8">
<meta http-equiv="Content-Security-Policy" content="${policy(web.cspSource)}">
${css.map(file => `<link rel="stylesheet" href="${asset(file)}">`).join('\n')}
<script type="module" src="${asset('embed.js')}"></script></head>
<body data-navigation="${escape(JSON.stringify(navigation))}"><div id="app"></div><div id="toasts" aria-live="polite"></div></body></html>`
}

/**
 * Handle one webview message. `forward` is the owner forwarder, `inflight`
 * the abort controllers by request id, `send` posts back to the page and
 * `editor` opens sources, and views in the browser. Exported for the transport tests.
 */
async function receive(message, { forward, inflight, send, editor }) {
  const { type, id } = message || {}
  if (type === 'abort') return inflight.get(id)?.abort()
  if (type === 'read') return inflight.get(id)?.read?.()
  if (type === 'open') return editor.open(message.path, message.line)
  if (type === 'view') return editor.view(String(message.query))
  if (type !== 'fetch') return
  if (!Number.isSafeInteger(id) || inflight.has(id)) return
  const ctrl = new AbortController()
  inflight.set(id, ctrl)
  try {
    const answer = await forward(message, ctrl.signal)
    if (ctrl.signal.aborted) return
    const { stream, ...head } = answer
    send({ type: 'response', id, ...head, ...(stream ? { streaming: true } : {}) })
    if (!stream) return
    // A message is delivered long before its part is read. Parts wait while the page has too many of them.
    const parts = []
    let unread = 0, wake = () => {}
    ctrl.read = () => { unread -= parts.shift() ?? 0; wake() }
    ctrl.signal.addEventListener('abort', () => wake(), { once: true })
    for await (const body of stream) {
      if (ctrl.signal.aborted) return
      parts.push(body.length)
      unread += body.length
      await send({ type: 'chunk', id, body })
      while (unread >= WINDOW && !ctrl.signal.aborted) await new Promise(resolve => { wake = resolve })
    }
    if (ctrl.signal.aborted) return
    send({ type: 'end', id })
  } catch (e) {
    if (!ctrl.signal.aborted) send({ type: 'response', id, error: e.message || String(e) })
  } finally { inflight.delete(id) }
}
exports.receive = receive
exports.page = page

exports.workbenches = function (v, context, project, binary, report) {
  const { window, workspace, Uri } = v
  const media = Uri.joinPath(context.extensionUri, 'media')
  let main

  /** Where this project's owner is: the hosted connection, else the checkout's store and branch. */
  function source() {
    if (project.hosted) return project.hosted
    const args = [...(project.store ? ['--store', project.store] : []), ...(project.branch ? ['--branch', project.branch] : [])]
    return { binary, cwd: project.root.fsPath, args }
  }

  // Sources a Workbench names are paths below the checkout root.
  const editor = {
    open: (file, line) => project.reveal(file, Number.isInteger(line) ? { start: { line, character: 0 }, end: { line, character: 0 } } : undefined),
  }

  /** A Workbench panel over `where` (see source()); `onClose` runs once it is gone. */
  function open({ title, where, navigation, follow, onClose }) {
    const panel = window.createWebviewPanel('tensorlane.workbench', title,
      { viewColumn: v.ViewColumn.Beside, preserveFocus: false },
      { enableScripts: true, localResourceRoots: [media], retainContextWhenHidden: true })
    const web = panel.webview
    let forwarder = owner(where), closed = false
    const inflight = new Map()
    const send = async message => { if (!closed) await web.postMessage(message).then(undefined, report) }
    // A server of several projects does not say which one this connection is for.
    const html = (where, navigation) => page(v, web, media, { ...navigation, project: where.project })
    const subscriptions = [web.onDidReceiveMessage(message => {
      if (message?.type === 'failed') return report(Error('Workbench failed to start. ' + message.message))
      receive(message, { forward: (m, s) => forwarder.forward(m, s), inflight, send,
        editor: { ...editor, view: async query => v.env.openExternal(Uri.parse(await forwarder.address(query))) } }).catch(report)
    })]
    if (follow) {
      // Only the user's own cursor moves select in the Workbench, not a jump by a command.
      let timer
      const kinds = [v.TextEditorSelectionChangeKind.Keyboard, v.TextEditorSelectionChangeKind.Mouse]
      subscriptions.push(window.onDidChangeTextEditorSelection(({ textEditor, selections, kind }) => {
        const doc = textEditor.document
        if (!panel.visible || !kinds.includes(kind) || doc.languageId !== 'tlane' || doc.isDirty) return
        const file = path.relative(project.root.fsPath, doc.uri.fsPath).split(path.sep).join('/')
        if (doc.uri.scheme !== 'file' || file.startsWith('..')) return
        const { line, character } = selections[0].active
        clearTimeout(timer)
        timer = setTimeout(() => send({ type: 'cursor', path: file, line, character }), 120)
      }), workspace.onDidSaveTextDocument(doc => {
        if (doc.uri.scheme === 'file' && !path.relative(project.root.fsPath, doc.uri.fsPath).startsWith('..')) send({ type: 'saved' })
      }), { dispose: () => clearTimeout(timer) })
    }
    web.html = html(where, navigation)
    panel.onDidDispose(() => {
      closed = true
      for (const ctrl of inflight.values()) ctrl.abort()
      forwarder.close()
      for (const s of subscriptions) s.dispose()
      onClose?.()
    })
    return {
      panel,
      navigate(next) { panel.reveal(undefined, true); send({ type: 'navigate', navigation: next }) },
      /** Point the panel at another owner (store, branch or connection changed). */
      restart(where, navigation) {
        for (const ctrl of inflight.values()) ctrl.abort()
        forwarder.close()
        forwarder = owner(where)
        web.html = html(where, navigation)
      },
    }
  }

  /** Open this project's Workbench at `navigation` ({commit, plan, view, tab, table, node}). */
  function show(navigation = {}) {
    if (!project.hosted && !workspace.isTrusted) throw Error('Trust this workspace to open the Workbench')
    if (main) return main.navigate(navigation)
    const where = source()
    main = open({ title: 'Tensorlane: ' + project.name, where, navigation, follow: true, onClose: () => { main = undefined } })
    main.where = JSON.stringify(where)
  }
  // Selecting another store, branch or Workbench connection reopens the panel there.
  const changed = project.onChange(() => {
    const where = source()
    if (!main || main.where === JSON.stringify(where)) return
    main.where = JSON.stringify(where)
    main.restart(where, {})
  })

  /** A finished preview: a second Workbench on the preview's temporary store. */
  function preview(table, sample) {
    open({ title: 'Preview: ' + project.ide.bindingName(table), navigation: { tab: 'data', table, commit: sample.commit },
      where: { binary, cwd: sample.root, args: ['--store', path.join(sample.root, '.tensorlane'), '--branch', 'scratch'] },
      onClose: () => sample.close().catch(report) })
  }

  return {
    show,
    preview,
    /** The graph, at a table when `from` names one; a title button passes its file and editor group instead. */
    graph: (from, node) => show({ tab: 'lineage', ...(typeof from === 'string' ? { table: from, node } : {}) }),
    plan(table) {
      if (project.dirty()) window.setStatusBarMessage('$(warning) Plan reads saved files. Save to include your edits.', 6000)
      return show({ plan: true, tab: 'lineage', table })
    },
    inspect: (table, commit) => show({ tab: table ? 'data' : 'lineage', table, ...(commit ? { commit } : {}) }),
    failures: () => show({ view: 'history' }),
    /** A run: its commit when it published one, else the History page. */
    async execution(id) {
      if (!id) throw Error('No recorded run for this snapshot')
      const job = project.hosted ? null : await project.reader.status(id)
      const commit = job?.commit || job?.progress?.state?.Succeeded
      return show(commit ? { commit, tab: 'lineage' } : { view: 'history' })
    },
    dispose() { changed.dispose(); main?.panel.dispose() },
  }
}
