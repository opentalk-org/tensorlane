// Runs inside the extension host on the temporary project created by protocol.py.
const assert = require('node:assert/strict')
const { commands, extensions, Position, Range, Uri, window, workspace } = require('vscode')

async function graphTab() {
  const groups = window.tabGroups
  const open = () => groups.all.some(g => g.tabs.some(t => t.label.startsWith('Tensorlane: ')))
  let subscription, timer
  try {
    await new Promise((resolve, reject) => {
      timer = setTimeout(() => reject(Error('Tensorlane graph tab did not open')), 5000)
      subscription = groups.onDidChangeTabs(() => { if (open()) resolve() })
      if (open()) resolve()
    })
  } finally {
    clearTimeout(timer)
    subscription?.dispose()
  }
}

async function waitForDefinitions(definitions) {
  // VS Code has no event for registering another definition provider.
  const deadline = AbortSignal.timeout(5000)
  do {
    const links = await definitions()
    if (links.length) return links
    await new Promise(setImmediate)
  } while (!deadline.aborted)
  assert.fail('Definition provider did not return a location')
}

exports.run = async () => {
  const root = workspace.workspaceFolders[0].uri
  const nested = workspace.getConfiguration('tensorlane').get('executable') === 'tl'
  const uri = Uri.joinPath(root, nested ? 'first' : '.', 'main.tlane')
  const doc = await workspace.openTextDocument(uri)
  await window.showTextDocument(doc)
  assert.equal(doc.languageId, 'tlane')
  await extensions.getExtension('tensorlane.tensorlane').activate()
  const call = (name, ...args) => commands.executeCommand('vscode.execute' + name + 'Provider', uri, ...args)
  const hover = async () => (await call('Hover', new Position(4, 5)))[0].contents.map(m=>m.value).join('\n')
  assert.match((await hover()).replaceAll('&nbsp;', ' '), /per key/)
  const defs = await call('Definition', new Position(4, 16))
  assert(defs.some(d => (d.uri || d.targetUri).fsPath.endsWith('ops.py')))
  const complete = await call('CompletionItem', new Position(5, 9))
  assert(complete.items.some(i => i.label === 'amount'))
  // No buttons above the tables of a local project.
  assert.deepEqual((await call('CodeLens', 10)).map(l => l.command?.title), [])
  // As from a table: the Workbench opens on it.
  await commands.executeCommand('tensorlane.graph', 'main.tlane:balances')
  await graphTab()
  const editor = await window.showTextDocument(doc)
  assert(!doc.isDirty && doc.lineAt(4).text === 'let balances = reconcile(')
  assert(await editor.edit(edit => edit.replace(new Range(4, 4, 4, 12), 'accounts')))
  assert.match(await hover(), /accounts/)
  await commands.executeCommand('workbench.action.files.revert')
  if (nested) {
    const second = Uri.joinPath(root, 'second', 'main.tlane')
    await window.showTextDocument(await workspace.openTextDocument(second), { preview: false })
    const definitions = async () => commands.executeCommand('vscode.executeDefinitionProvider', second, new Position(4, 16))
    const links = await waitForDefinitions(definitions)
    const siblingOps = Uri.joinPath(root, 'second', 'ops.py').fsPath
    assert.deepEqual(links.map(d => (d.uri || d.targetUri).fsPath), [siblingOps])
    await commands.executeCommand('tensorlane.restart')
    assert.deepEqual((await definitions()).map(d => (d.uri || d.targetUri).fsPath), [siblingOps])
    assert.match(await hover(), /balances/)
  }
  console.log('Tensorlane VS Code smoke test passed', nested ? 'two repositories, tl outside PATH' : 'explicit CLI')
}
