// Runs inside the extension host on the temporary project created by protocol.py.
const assert = require('node:assert/strict')
const { commands, extensions, Position, Range, Uri, window, workspace } = require('vscode')

exports.run = async () => {
  const root = workspace.workspaceFolders[0].uri
  const nested = workspace.getConfiguration('tensorlane').get('executable') === 'tl'
  const uri = Uri.joinPath(root, nested ? 'first' : '.', 'main.tlane')
  const doc = await workspace.openTextDocument(uri)
  await window.showTextDocument(doc)
  assert.equal(doc.languageId, 'tlane')
  await extensions.getExtension('tensorlane.tensorlane').activate()
  const call = (name, ...args) => commands.executeCommand('vscode.execute' + name + 'Provider', uri, ...args)
  const hover = async () => (await call('Hover', new Position(4, 5)))[0].contents[0].value
  assert.match((await hover()).replaceAll('&nbsp;', ' '), /per key/)
  const defs = await call('Definition', new Position(4, 16))
  assert(defs.some(d => (d.uri || d.targetUri).fsPath.endsWith('ops.py')))
  const complete = await call('CompletionItem', new Position(5, 9))
  assert(complete.items.some(i => i.label === 'amount'))
  const lenses = await call('CodeLens', 10)
  assert(lenses.some(l => l.command?.command === 'tensorlane.graph'))
  assert(lenses.some(l => l.command?.title === 'Preview stored rows'))
  await commands.executeCommand('tensorlane.graph')
  const graphOpen = () => window.tabGroups.all.some(g => g.tabs.some(t => t.label.includes('Tensorlane · main.tlane')))
  for (let i = 0; i < 50 && !graphOpen(); i++)
    await new Promise(resolve => setTimeout(resolve, 100))
  assert(graphOpen())
  const editor = await window.showTextDocument(doc)
  assert(!doc.isDirty && doc.lineAt(4).text === 'let balances = reconcile(')
  assert(await editor.edit(edit => edit.replace(new Range(4, 4, 4, 12), 'accounts')))
  assert.match(await hover(), /accounts/)
  await commands.executeCommand('workbench.action.files.revert')
  if (nested) {
    const second = Uri.joinPath(root, 'second', 'main.tlane')
    await window.showTextDocument(await workspace.openTextDocument(second), { preview: false })
    const definitions = async () => commands.executeCommand('vscode.executeDefinitionProvider', second, new Position(4, 16))
    let links = []
    for (let i = 0; i < 50 && !links.length; i++) {
      await new Promise(resolve => setTimeout(resolve, 100))
      links = await definitions()
    }
    const siblingOps = Uri.joinPath(root, 'second', 'ops.py').fsPath
    assert.deepEqual(links.map(d => (d.uri || d.targetUri).fsPath), [siblingOps])
    await commands.executeCommand('tensorlane.restart')
    assert.deepEqual((await definitions()).map(d => (d.uri || d.targetUri).fsPath), [siblingOps])
    assert.match(await hover(), /balances/)
  }
  console.log('Tensorlane VS Code smoke test passed', nested ? 'two repositories, tl outside PATH' : 'explicit CLI')
}
