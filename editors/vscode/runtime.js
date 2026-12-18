// Attach explicitly to one Workbench per repository. Leave language requests offline.
const { contains } = require('./launch')
const { basename } = require('node:path')
const { execFile } = require('node:child_process')
const { promisify } = require('node:util')

const execute = promisify(execFile)
const title = (node, state) => {
  const n = node.recompute_rows
  const count = (Number.isSafeInteger(n) && n >= 0 || typeof n === 'string' && /^\d+$/.test(n))
    ? ` · ${n} to recompute` : ''
  return `${state.branch}@${state.commit.slice(0, 8)} · ${node.status || 'unknown'}${count}`
}
const item = (vscode, name, description, command) => {
  const result = new vscode.TreeItem(name)
  result.description = description
  result.command = command
  return result
}
function command(key, title, ...args) {
  return { command: 'tensorlane.' + key, title, arguments: args }
}

exports.attach = function (vscode, folder, binary, client, shared, changed, root) {
  const { window, workspace } = vscode
  let remote, timer, disposed
  const supported = new Set()
  const scope = root.fsPath
  const name = basename(scope)
  const state = () => remote?.state
  const dirty = () => workspace.textDocuments.some(d =>
    d.isDirty && contains(root, d.uri))
  function notify() {
    changed.fire()
    for (const provider of client.getFeature('textDocument/codeLens')?.getAllProviders() || [])
      provider.onDidChangeCodeLensEmitter.fire()
  }
  async function refresh(branch = state()?.branch, commit) {
    clearTimeout(timer)
    const snapshot = await remote?.refresh(branch, commit)
    if (!snapshot || disposed) return
    updated(snapshot, commit)
  }
  function updated(snapshot, commit) {
    notify()
    if (snapshot.jobs?.some(j => ['queued', 'running'].includes(j.status))) {
      timer = setTimeout(() => refresh(snapshot.branch, commit).catch(error => {
        if (error.name !== 'AbortError') window.showWarningMessage('Tensorlane refresh stopped. ' + error.message)
      }), 5000)
    }
  }
  const api = {
    async discover() {
      const { stdout } = await execute(binary, ['--help'], { cwd: scope, timeout: 5000, windowsHide: true })
      for (const match of stdout.matchAll(/^\s+(plan|run|retry|cancel|sql)\s/gm)) supported.add(match[1])
      for (const name of supported) await vscode.commands.executeCommand('setContext', 'tensorlane.' + name + 'Available', true)
      notify()
    },
    async connect() {
      const url = await window.showInputBox({ prompt: 'Workbench origin', placeHolder: 'http://127.0.0.1:7749' })
      if (!url) return
      const project = await window.showInputBox({ prompt: 'Hosted project name, or leave empty for local' })
      if (project === undefined) return
      const token = await window.showInputBox({ password: true, prompt: 'Access token for this session' })
      if (token === undefined) return
      const next = shared.workbench(url.trim(), token, project.trim())
      const snapshot = await next.refresh()
      if (!snapshot || disposed) return next.cancel()
      clearTimeout(timer)
      remote?.cancel()
      remote = next
      updated(snapshot)
    },
    refresh,
    async select() {
      const data = state()
      if (!data) return api.connect()
      const options = [
        ...new Set([data.branch, ...(data.branches || [])])
      ].map(branch => ({ label: branch, description: 'Head', branch }))
      for (const c of data.history || [])
        options.push({ label: c.id.slice(0, 12), description: c.message, branch: data.branch, commit: c.id })
      const pick = await window.showQuickPick(options)
      if (pick) await refresh(pick.branch, pick.commit)
    },
    async inspect(table) {
      if (!remote) await api.connect()
      if (!remote) return
      const uri = vscode.Uri.parse(remote.link(table))
      if ((await vscode.commands.getCommands(true)).includes('simpleBrowser.show'))
        return vscode.commands.executeCommand('simpleBrowser.show', uri.toString())
      return vscode.env.openExternal(uri)
    },
    async task(verb, target) {
      if (!['check', 'codegen'].includes(verb) && !supported.has(verb))
        throw Error(`The selected tl binary does not support ${verb}`)
      if (target && !/^[^\0-\x1f-][^\0-\x1f]*$/.test(target)) throw Error('Invalid target')
      if (verb === 'sql') {
        if (!target) throw Error('Select a stored table')
        const query = 'SELECT * FROM "' + target.replaceAll('"', '""') + '" LIMIT 3'
        const { stdout } = await execute(binary, ['sql', query, '--format', 'ndjson'],
          { cwd: scope, windowsHide: true, timeout: 10000, maxBuffer: 65536 })
        // A SQL result has no compiler identity. Keep it out of the live hover.
        const header = 'Stored sample · ' + target + ' · CLI store · ' + new Date().toISOString()
        const doc = await workspace.openTextDocument({ language: 'plaintext',
          content: header + '\n\n' + (stdout || 'No rows') })
        return window.showTextDocument(doc, { viewColumn: vscode.ViewColumn.Beside, preview: true })
      }
      if (verb !== 'check' && dirty())
        throw Error('Save project edits before running a disk-based command')
      const args = verb === 'codegen' ? ['check', '--codegen'] : [verb, ...(target ? [target] : [])]
      const task = new vscode.Task({ type: 'tensorlane', verb }, folder, args.join(' '),
        'Tensorlane', new vscode.ProcessExecution(binary, args, { cwd: scope }))
      return vscode.tasks.executeTask(task)
    },
    async submit(key, id, action) {
      const endpoint = remote
      const snapshot = state()
      const node = shared.archived(snapshot, id, key)
      if (!node || !snapshot.commit || dirty()) throw Error('Save project edits and refresh the active target')
      const label = action === 'slice' ? 'Refresh' : 'Keep'
      const slice = action === 'slice' ? await window.showInputBox({ prompt: 'Rows to refresh', value: '50',
        validateInput: n => /^[1-9]\d*$/.test(n) && Number.isSafeInteger(+n) ? null : 'Enter a positive row count' }) : null
      if (slice === undefined) return
      const choice = await window.showWarningMessage(
        `${label} ${key} on ${snapshot.branch} at ${snapshot.commit.slice(0, 12)}?`, { modal: true }, label)
      if (choice !== label || remote !== endpoint || disposed || dirty()) return
      const result = await endpoint.run(node, key, action, Number(slice))
      window.showInformationMessage('Tensorlane run ' + result.run_id)
      await refresh()
    },
    async lenses(doc, token, next) {
      const lenses = await next(doc, token) || []
      const data = state()
      const result = []
      for (const lens of lenses) {
        result.push(lens)
        if (lens.command?.command !== 'tensorlane.graph') continue
        const [key, id, temp] = lens.command.arguments
        lens.command.arguments = [key, id, doc.uri.toString()]
        if (temp) continue
        const add = (action, text, ...args) => result.push(new vscode.CodeLens(lens.range,
          command(action, text, doc.uri.toString(), ...args)))
        // CLI operations always refer to this checkout and its configured store.
        if (!data && !doc.isDirty) {
          if (supported.has('sql')) add('task', 'Preview stored rows', 'sql', key)
          if (supported.has('plan')) add('task', 'Plan / Explain', 'plan', key)
          if (supported.has('run')) add('task', 'Run', 'run', key)
        }
        const node = shared.archived(data, id, key)
        if (!node || !data.commit) continue
        add('inspect', 'Inspect ' + data.branch + '@' + data.commit.slice(0, 8), key)
        if (doc.isDirty || data !== remote.snapshot()) continue
        for (const action of ['keep','slice'])
          if (!shared.actionBlocker(node, action, data.head !== data.commit))
            add('submit', action === 'slice' ? 'Refresh slice' : 'Keep', key, id, action)
      }
      return result
    },
    invalidate() { remote?.cancel() },
    async hover(doc, position, token) {
      const session = remote
      if (!session || dirty()) return
      const version = doc.version
      const target = await client.sendRequest('tensorlane/target', {
        textDocument: { uri: doc.uri.toString() }, position: { line: position.line, character: position.character }
      }, token).catch(error => {
        if (!token.isCancellationRequested && ![-32800, -32801].includes(error.code)) throw error
      })
      if (!target || token.isCancellationRequested) return
      // VS Code waits on hover providers. Bound the remote contribution even
      // when a shared metadata refresh is still in flight.
      const data = session.snapshot() || await Promise.race([
        session.live().catch(() => undefined),
        new Promise(resolve => setTimeout(resolve, 650))
      ])
      if (!data || doc.version !== version || token.isCancellationRequested || remote !== session ||
          session.snapshot() !== data || dirty()) return
      const source = doc.getText()
      const node = shared.verified(data, target, source)
      if (!node) return
      const md = new vscode.MarkdownString()
      const producers = Object.keys(target.ops).length
      const combined = !target.column && producers > 1
      const description = combined ? data.branch + '@' + data.commit.slice(0, 8) +
        ' · ' + producers + ' producers complete' : title(node, data)
      md.appendText(description + ' · checked ' + new Date(session.checkedAt).toLocaleTimeString())
      if (!combined && node.reason) md.appendText(' · ' + String(node.reason))
      if (workspace.getConfiguration('tensorlane', doc.uri).get('hoverRows', false)) {
        const cancel = new AbortController()
        const sub = token.onCancellationRequested(() => cancel.abort())
        try {
          const values = await session.preview(target, source, cancel.signal)
          if (values) {
            const rows = target.column ? values.map(r => r[target.column]).filter(v => v !== undefined) : values
            if (rows.length) md.appendCodeblock(JSON.stringify(rows, null, 2), 'json')
            else if (!values.length) md.appendText(' · No rows in this page')
          }
        } catch (e) {
          if (e.name !== 'AbortError') md.appendText(' · Preview unavailable')
        } finally { sub.dispose() }
      }
      if (!token.isCancellationRequested && remote === session && session.snapshot() === data &&
          doc.version === version && !dirty()) return new vscode.Hover(md)
    },
    tree() {
      const data = state()
      const cmd = (name, ...args) => command(name, name, root.toString(), ...args)
      if (!data) return [item(vscode, 'Connect Workbench', name, cmd('connect'))]
      return [
        item(vscode, data.project || name, data.branch + ' · ' + (data.commit || '').slice(0, 10), cmd('select')),
        ...(data.jobs || []).map(j => item(vscode, 'Run ' + j.run_id, j.status, cmd('inspect'))),
        ...(data.workers || []).map(w => item(vscode, 'Worker ' + (w.id || w.worker), w.status, cmd('inspect'))),
        ...data.tables.map(t => item(vscode, t.name, t.rows == null ? '' : t.rows + ' rows', cmd('inspect', t.name)))
      ]
    },
    disconnect() { clearTimeout(timer); remote?.cancel(); remote = undefined; notify() },
    dispose() { disposed = true; clearTimeout(timer); remote?.cancel() }
  }
  return api
}
