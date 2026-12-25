const vscode = require('vscode')
const { LanguageClient } = require('vscode-languageclient/node')
const { window, workspace, commands, Uri } = vscode
const { project } = require('./src/project')
const { attach } = require('./runtime')
const { executable, projectRoot, contains } = require('./launch')
const path = require('node:path')

exports.activate = async context => {
  const sessions = new Map()
  await commands.executeCommand('setContext', 'tensorlane.active', true)
  const changed = new vscode.EventEmitter()
  const shared = await import('./media/dist/editor.js')
  const ide = Object.assign({},...await Promise.all(['client','plan','data','scratch'].map(name=>import('./media/dist/ide/'+name+'.js'))))
  const active = () => window.activeTextEditor?.document
  const report = e => {
    if(e.name==='AbortError') return
    if(!e.show) return window.showErrorMessage('Tensorlane · ' + e.message)
    window.showErrorMessage(e.message,'Go to error','Problems').then(choice=>{
      if(choice==='Go to error') return e.show()
      if(choice==='Problems') return commands.executeCommand('workbench.actions.view.problems')
    }).catch(report)
  }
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
        middleware: {
          provideCodeLenses: (...args) => runtime.lenses(...args),
          async provideHover(doc,position,token,next) {
            if(owner(doc.uri)!==entry) return
            const version=doc.version
            const [symbol,live]=await Promise.all([next(doc,position,token),
              runtime.hover(doc,position,token).catch(e=>{ if(!token.isCancellationRequested) report(e) })])
            if(token.isCancellationRequested || doc.version!==version || owner(doc.uri)!==entry) return
            if(!live || !symbol) return symbol || live
            // Keep compiler Markdown and data outside the command allowlist.
            const [header,...preview]=live.contents
            if(!local.enabled) return new vscode.Hover([header,...symbol.contents,...preview],symbol.range)
            const description=symbol.contents.map(m=>m.value).join('\n\n')
            // The first section is the declaration. Explain carries the operation details.
            const [schema]=description.split('\n\n---\n\n')
            // The live header already names the table above its typed declaration.
            const declaration=schema.replace(/^\*\*table\*\* [^\n]+\n\n(?=```)/,'')
            return new vscode.Hover([header,new vscode.MarkdownString(declaration),...preview],symbol.range)
          }
        }
      })
    const local=project(vscode,context,root,client,binary,ide,()=>runtime.notify(),report)
    const runtime = attach(vscode, folder, binary, client, shared, changed, root, local)
    const watcher = workspace.createFileSystemWatcher(new vscode.RelativePattern(root,
      '**/{*.tlane,*.py,*.pyi,*.rs,*.toml,*.lock,.gitignore,.git/HEAD,.git/index}'))
    const resources = [watcher, runtime, client]
    const entry = { root, folder, runtime, client, local, dispose() {
      if (sessions.get(id) !== entry) return
      sessions.delete(id)
      for (const resource of resources) resource.dispose()
      changed.fire()
    } }
    sessions.set(id, entry)
    for (const [event, type] of [['onDidCreate',1], ['onDidChange',2], ['onDidDelete',3]]) {
      resources.push(watcher[event](uri => {
        if (owner(uri)!==entry) return
        runtime.invalidate()
        if (client.isRunning()) client.sendNotification('workspace/didChangeWatchedFiles',
          { changes: [{ uri: uri.toString(), type }] }).catch(report)
      }))
    }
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
  register('openChange',async (uri,key,hash)=>(await session(uri)).local.changes.review(key,hash))
  register('runChanges',async item=>{
    const uri=typeof item==='string'?item:item?.rootUri?.toString()
    return (await session(uri)).local.changes.run()
  })
  register('replan',async item=>(await session(item?.rootUri?.toString())).local.refresh(true))
  // A hover link passes a table; the editor's title button passes the file it is on.
  register('graph', async (from, node, uri) => {
    const file = typeof from === 'string' ? uri : from
    const doc = file ? await workspace.openTextDocument(Uri.parse(String(file))) : active()
    if (doc?.languageId !== 'tlane') throw Error('Open a .tlane file first')
    const { local } = await session(doc.uri.toString())
    return local.workbench.graph(from, node)
  })
  register('diff',async uri=>(await session(uri)).local.workbench.plan())
  register('preview',async item=>{
    const {local}=await session(item?.root)
    const doc=local.active()
    if(!doc) throw Error('Open a .tlane file first')
    const tables=(await local.graph(doc)).tables.filter(t=>!t.temp)
    const target=item?.target||await window.showQuickPick(tables.map(t=>t.name),{title:'Preview in a temporary store'})
    if(!target || !tables.some(t=>t.name===target)) return
    const sample=await local.preview(target,doc)
    if(!sample) return
    try { local.workbench.preview(target,sample) } catch(e) { await sample.close(); throw e }
  })
  register('reveal',async (uri,file,range)=>(await session(uri)).local.reveal(file,range))
  register('tagRun',async item=>(await session(item?.root)).local.tags.create(item?.run))
  register('failures',async uri=>(await session(uri)).local.workbench.failures())
  register('tags',async uri=>(await session(uri)).local.tags.browse())
  register('open',async()=>{
    const [uri]=await window.showOpenDialog({canSelectMany:false,filters:{Tensorlane:['tlane']}})||[]
    if(uri) await window.showTextDocument(uri)
  })
  for(const name of ['inspectTable','planTable','runTable','force'])
    register(name,async item=>{
      const {local}=await session(item?.root)
      const key=item?.target
      if(item?.hash && local.state()?.plan?.plan_hash!==item.hash) throw Error('Plan changed. Refresh the pipeline.')
      if(!key) throw Error('Select a table in Source Control')
      if(name==='inspectTable') return local.workbench.inspect(key)
      if(name==='planTable') return local.workbench.plan(item.decision||key)
      if(item.hash && name==='runTable') return local.changes.run(key)
      return local.run(key,name==='force'?'refresh':'run')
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
        const graph = await current.local.graph(doc)
        target = await window.showQuickPick([...graph.tables.filter(t => !t.temp).map(t => t.name),...(action==='sql'?[]:[graph.file,...graph.presets])])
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
  } }, workspace.registerTextDocumentContentProvider('tensorlane-run',{
    provideTextDocumentContent:async uri=>{
      const file=uri.with({scheme:'file',query:''})
      const entry=owner(file)
      if(!entry?.local.enabled || !uri.query) throw Error('Select the local project for this run')
      const target=path.relative(entry.root.fsPath,file.fsPath).split(path.sep).join('/')
      return entry.local.reader.source(uri.query,target)
    }
  }),workspace.registerTextDocumentContentProvider('tensorlane-source',{
    provideTextDocumentContent:async uri=>{
      const file=uri.with({scheme:'file'})
      const entry=owner(file)
      const doc=entry?.local.active()
      if(!doc) throw Error('Open the importing pipeline first')
      const target=path.relative(entry.root.fsPath,file.fsPath).split(path.sep).join('/')
      return entry.client.sendRequest('tensorlane/source',{textDocument:{uri:doc.uri.toString()},path:target})
    }
  }),workspace.onDidSaveTextDocument(doc=>owner(doc.uri)?.runtime.invalidate()),
  workspace.onDidCloseTextDocument(doc=>owner(doc.uri)?.local.close(doc)),workspace.onDidChangeWorkspaceFolders(() => {
    for (const entry of sessions.values())
      if (workspace.getWorkspaceFolder(entry.root)?.uri.toString() !== entry.folder.uri.toString()) entry.dispose()
    return openDocuments()
  }), workspace.onDidChangeConfiguration(event => {
    if (event.affectsConfiguration('tensorlane')) return restart()
  }), workspace.onDidOpenTextDocument(open),
  workspace.onDidChangeTextDocument(({ document }) => owner(document.uri)?.runtime.invalidate()))
  const local = await import('./media/local.mjs')
  await Promise.all([local.install(vscode, context).catch(report), openDocuments()])
}
