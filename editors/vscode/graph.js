const vscode = require('vscode')
const fs = require('node:fs')
const path = require('node:path')

exports.show = function (context, document, graph, active) {
  const version = document.version
  const media = vscode.Uri.joinPath(context.extensionUri, 'media')
  const panel = vscode.window.createWebviewPanel('tensorlane.graph',
    'Tensorlane · ' + graph.file, vscode.ViewColumn.Beside, {
      enableScripts: true, localResourceRoots: [media]
    })
  const view = panel.webview
  const asset = name => view.asWebviewUri(vscode.Uri.joinPath(media, name))
  const sprite = fs.readFileSync(path.join(media.fsPath, 'shared/sprite.svg'), 'utf8')
  view.onDidReceiveMessage(message => {
    if (message.type === 'ready') return view.postMessage({ graph, active })
    if (message.type !== 'reveal') return
    const node = graph.nodes.find(n => n.id === message.node)
    if (!node?.range) return
    if (document.isClosed || document.version !== version) {
      vscode.window.showInformationMessage('Source changed. Reopen the graph for the latest snapshot.')
      return
    }
    const { start, end } = node.range
    vscode.window.showTextDocument(document, { viewColumn: vscode.ViewColumn.One, preserveFocus: true,
      selection: new vscode.Range(start.line, start.character, end.line, end.character) })
  })
  view.html = `<!doctype html><html><head><meta charset="utf-8">
    <meta http-equiv="Content-Security-Policy" content="default-src 'none'; script-src ${view.cspSource}; style-src ${view.cspSource} 'unsafe-inline'">
    <link rel="stylesheet" href="${asset('shared/style.css')}">
    <style>body{height:100vh;padding:0}.actions small{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}</style>
    </head><body>${sprite}<section id="graph"></section>
    <script type="module" src="${asset('graph.mjs')}"></script></body></html>`
  context.subscriptions.push(panel)
}
