const vscode = require('vscode')
const { LanguageClient } = require('vscode-languageclient/node')
const { window, workspace, commands, languages, Uri } = vscode
const { show } = require('./graph')
const { attach } = require('./runtime')
const { executable, projectRoot, contains } = require('./launch')
const path = require('node:path')

exports.activate = async context => {
  const sessions = new Map()
  await commands.executeCommand('setContext', 'tensorlane.active', true)
  const changed = new vscode.EventEmitter()
  const shared = await import('./media/shared/editor.js')
  const active = () => window.activeTextEditor?.document
  const report = e => { if (e.name !== 'AbortError') window.showErrorMessage('Tensorlane · ' + e.message) }
  const register = (name, action) => context.subscriptions.push(
    commands.registerCommand('tensorlane.' + name, async (...args) => {
      try { return await action(...args) } catch (e) { report(e) }
    }))
  function owner(resource) {
    let match
    for (const entry of sessions.values())
      if (contains(entry.root, resource) && (!match || entry.root.path.length > match.root.path.length))
        match = entry
    return match
  }
  async function session(uri) {
    const resource = uri ? Uri.parse(uri) : active()?.uri
    if (!resource && sessions.size === 1) return sessions.values().next().value
    const folder = resource ? workspace.getWorkspaceFolder(resource) :
      workspace.workspaceFolders?.length === 1 && workspace.workspaceFolders[0]
    if (!folder || folder.uri.scheme !== 'file') throw Error('Open a .tlane file in a Tensorlane workspace')
    const entry = owner(resource || folder.uri)
    if (entry) return entry
    // Commands such as Check Project can activate the extension before any pipeline is open.
    await start(folder, resource ? path.dirname(resource.fsPath) : folder.uri.fsPath)
    const value = owner(resource || folder.uri)
    if (!value) throw Error('Language server unavailable. Check the Tensorlane output and restart the server.')
    return value
  }

  let binaryPromise
  function locate() {
    return binaryPromise ??= executable(workspace.getConfiguration('tensorlane').get('executable', 'tl'))
      .catch(error => {
        window.showErrorMessage('Tensorlane · ' + error.message, 'Open Settings', 'Retry').then(choice => {
          if (choice === 'Open Settings') return commands.executeCommand('workbench.action.openSettings', 'tensorlane.executable')
          if (choice === 'Retry') return restart()
        }).catch(report)
      })
  }

  const starting = new Map()
  function open(doc) {
    if (doc.uri.scheme !== 'file' || doc.languageId !== 'tlane') return
    const folder = workspace.getWorkspaceFolder(doc.uri)
    if (!folder) return
    const dir = path.dirname(doc.uri.fsPath)
    if (starting.has(dir)) return starting.get(dir)
    const work = start(folder, dir).catch(report).finally(() => {
      if (starting.get(dir) === work) starting.delete(dir)
    })
    starting.set(dir, work)
    return work
  }

  async function start(folder, dir) {
    const pending = locate()
    const binary = await pending
    if (!binary) return
    const root = Uri.file(await projectRoot(folder.uri.fsPath, dir))
    if (pending !== binaryPromise || workspace.getWorkspaceFolder(root)?.uri.toString() !== folder.uri.toString()) return
    const id = root.toString()
    if (sessions.has(id)) return
    const selector = { scheme: 'file', language: 'tlane', pattern: new vscode.RelativePattern(root, '**/*.tlane') }
    const client = new LanguageClient('tlane', 'Tensorlane · ' + path.basename(root.fsPath),
      { command: binary, args: ['lsp'], options: { cwd: root.fsPath } },
      { workspaceFolder: folder, documentSelector: [selector],
        initializationOptions: { tensorlane: { watchFiles: true, graphCommand: true } },
        middleware: { provideCodeLenses: (...args) => runtime.lenses(...args) }
      })
    const runtime = attach(vscode, folder, binary, client, shared, changed, root)
    const watcher = workspace.createFileSystemWatcher(new vscode.RelativePattern(root,
      '**/{*.tlane,*.py,*.pyi,*.rs,*.toml,*.lock,.gitignore,.git/HEAD,.git/index}'))
    const resources = [watcher, runtime, client]
    const entry = { root, folder, runtime, client, dispose() {
      if (sessions.get(id) !== entry) return
      sessions.delete(id)
      for (const resource of resources) resource.dispose()
      changed.fire()
    } }
    sessions.set(id, entry)
    for (const [event, type] of [['onDidCreate',1], ['onDidChange',2], ['onDidDelete',3]]) {
      resources.push(watcher[event](uri => {
        runtime.invalidate()
        if (client.isRunning()) client.sendNotification('workspace/didChangeWatchedFiles',
          { changes: [{ uri: uri.toString(), type }] }).catch(report)
      }))
    }
    resources.push(languages.registerHoverProvider(selector, { provideHover: (...args) => runtime.hover(...args) }))
    try {
      await client.start()
      if (sessions.get(id) !== entry) return
      changed.fire()
      await runtime.discover().catch(report)
    } catch (e) {
      if (sessions.get(id) !== entry) return
      entry.dispose()
      report(e)
    }
  }

  const openDocuments = () => Promise.all(workspace.textDocuments.map(open))
  function restart() {
    starting.clear()
    binaryPromise = undefined
    for (const entry of sessions.values()) entry.dispose()
    return openDocuments()
  }
  register('restart', restart)
  register('graph', async (key, node, uri) => {
    const doc = uri ? await workspace.openTextDocument(Uri.parse(uri)) : active()
    if (doc?.languageId !== 'tlane') throw Error('Open a .tlane file first')
    const version = doc.version
    const { client } = await session(doc.uri.toString())
    const graph = await client.sendRequest('tensorlane/graph', { textDocument: { uri: doc.uri.toString() } })
    if (!doc.isClosed && version === doc.version) show(context, doc, graph, node)
  })
  for (const action of ['connect','disconnect','refresh','select','inspect','task','submit'])
    register(action, async (uri, ...args) => (await session(uri)).runtime[action](...args))
  for (const action of ['check','codegen','sql','plan','run','retry','cancel'])
    register(action, async () => {
      const current = await session()
      let target
      if (['sql','plan','run'].includes(action)) {
        const doc = active()
        if (doc?.languageId !== 'tlane') throw Error('Select a pipeline first')
        const graph = await current.client.sendRequest('tensorlane/graph', {
          textDocument: { uri: doc.uri.toString() }
        })
        target = await window.showQuickPick(graph.tables.filter(t => !t.temp).map(t => t.name))
        if (!target) return
      }
      if (action === 'cancel' || action === 'retry') {
        target = await window.showInputBox({ prompt: 'Run ID in the CLI project' })
        if (!target) return
      }
      return current.runtime.task(action, target)
    })
  context.subscriptions.push(changed, { dispose() {
    for (const entry of sessions.values()) entry.dispose()
  } }, window.registerTreeDataProvider('tensorlane.project', {
    onDidChangeTreeData: changed.event, getTreeItem: item => item,
    getChildren: () => [...sessions.values()].flatMap(s => s.runtime.tree())
  }), workspace.onDidChangeWorkspaceFolders(() => {
    for (const entry of sessions.values())
      if (workspace.getWorkspaceFolder(entry.root)?.uri.toString() !== entry.folder.uri.toString()) entry.dispose()
    return openDocuments()
  }), workspace.onDidChangeConfiguration(event => {
    if (event.affectsConfiguration('tensorlane.executable')) return restart()
  }), workspace.onDidOpenTextDocument(open),
  workspace.onDidChangeTextDocument(({ document }) => owner(document.uri)?.runtime.invalidate()))
  const local = await import('./media/local.mjs')
  await Promise.all([local.install(vscode, context).catch(report), openDocuments()])
}
