// Package only the shared assets needed by the extension. Source remains in ui/.
const fs = require('node:fs')
const path = require('node:path')
const target = path.join(__dirname, 'media/shared')
fs.mkdirSync(target, { recursive: true })
const root = path.join(__dirname, '../..')
const ui = path.join(root, 'ui')
for (const name of ['actions.js', 'editor.js', 'graph.js', 'presentation.js', 'session.js',
  'style.css','grid.js','grid.css','player.js', 'assets/tlane.wasm', 'assets/tree-sitter.wasm', 'assets/tree-sitter.js',
  'assets/web-tree-sitter.LICENSE']) {
  fs.copyFileSync(path.join(ui, name), path.join(target, path.basename(name)))
}
const html = fs.readFileSync(path.join(ui, 'index.html'), 'utf8')
fs.cpSync(path.join(ui,'ide'),path.join(target,'ide'),{recursive:true})
fs.writeFileSync(path.join(target,'console.html'),html.match(/<footer>[^]*?<\/footer>/)[0])
fs.writeFileSync(path.join(target, 'sprite.svg'), html.match(/<svg class="sprite"[^]*?<\/svg>/)[0])
fs.writeFileSync(path.join(target, 'package.json'), '{"type":"module"}\n')
const query = fs.readFileSync(path.join(root, 'editors/tree-sitter-tlane/queries/highlights.scm'), 'utf8')
fs.writeFileSync(path.join(target, 'highlights.scm'), query)
